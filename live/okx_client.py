"""OKX V5 USDT linear swaps adapted to the common integer-lot gateway."""
from __future__ import annotations
import asyncio
import base64
import hashlib
import hmac
import json
import time
from datetime import datetime, timezone
from decimal import Decimal, ROUND_CEILING
from typing import Any
from urllib.parse import urlencode
import aiohttp
from .exchange import ContractSpec, ExchangeError
from .logging_setup import event


class OKXError(ExchangeError):
    pass


def instrument(symbol: str) -> str:
    return {'BTCUSDT': 'BTC-USDT-SWAP', 'ETHUSDT': 'ETH-USDT-SWAP'}[symbol]


def symbol_of(inst: str) -> str:
    return {'BTC-USDT-SWAP': 'BTCUSDT', 'ETH-USDT-SWAP': 'ETHUSDT'}[inst]


class OKXClient:
    def __init__(self, *, api_key=None, api_secret=None, passphrase=None,
                 host='https://www.okx.com', live_trading=False, demo=True):
        self.api_key, self.api_secret, self.passphrase = api_key, api_secret, passphrase
        self.host, self.live_trading, self.demo = host.rstrip('/'), live_trading, demo
        self._session = None
        self._contracts: dict[str, ContractSpec] = {}
        self._lots: dict[str, Decimal] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        self._last: dict[str, float] = {}

    async def close(self):
        if self._session is not None:
            await self._session.close()

    def _headers(self, timestamp, method, request_path, payload):
        if not all((self.api_key, self.api_secret, self.passphrase)):
            raise RuntimeError('OKX credentials are required for private requests')
        signature = base64.b64encode(hmac.new(self.api_secret.encode(),
            (timestamp + method.upper() + request_path + payload).encode(), hashlib.sha256).digest()).decode()
        result = {'OK-ACCESS-KEY': self.api_key, 'OK-ACCESS-SIGN': signature,
                  'OK-ACCESS-TIMESTAMP': timestamp, 'OK-ACCESS-PASSPHRASE': self.passphrase}
        if self.demo:
            result['x-simulated-trading'] = '1'
        return result

    async def _request(self, method, path, *, params=None, body=None, private=True):
        if method != 'GET' and not self.live_trading:
            raise RuntimeError('OKX mutation blocked because OKX_LIVE_TRADING is false')
        query = urlencode(params or {})
        request_path = path + ('?' + query if query else '')
        payload = '' if body is None else json.dumps(body, separators=(',', ':'))
        # Independent endpoint pacing, below documented per-endpoint ceilings.
        key = method + path
        lock = self._locks.setdefault(key, asyncio.Lock())
        async with lock:
            interval = .25 if method == 'GET' and '/account/' in path else .11 if method == 'GET' or 'algo' in path or '/account/' in path else .05
            wait = interval - (time.monotonic() - self._last.get(key, 0))
            if wait > 0:
                await asyncio.sleep(wait)
            self._last[key] = time.monotonic()
        if self._session is None:
            self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15))
        headers = {'Content-Type': 'application/json'}
        if private:
            timestamp = datetime.now(timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z')
            headers.update(self._headers(timestamp, method, request_path, payload))
        started = time.monotonic()
        event('API_REQUEST', method=method, path=path, operation_id=body.get('clOrdId') if isinstance(body, dict) else None,
              symbol=body.get('instId') if isinstance(body, dict) else None,
              size=body.get('sz') if isinstance(body, dict) else None, price=body.get('px') if isinstance(body, dict) else None)
        async with self._session.request(method, self.host + request_path,
                                         headers=headers, data=payload or None) as response:
            raw = await response.text()
            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                raise OKXError(response.status if response.status >= 400 else 502, 'BAD_RESPONSE', 'non-JSON response')
            rows = data.get('data', [])
            order_errors = [
                {key: row[key] for key in ('instId', 'ordId', 'clOrdId', 'sCode', 'sMsg') if key in row}
                for row in rows if isinstance(row, dict) and str(row.get('sCode', '0')) != '0'
            ] if isinstance(rows, list) else []
            event('API_RESPONSE', method=method, path=path, status=response.status,
                  error_code=data.get('code'), order_errors=order_errors,
                  elapsed_ms=(time.monotonic()-started)*1000)
            if response.status >= 400 or str(data.get('code')) != '0' or order_errors:
                code = str(data.get('code', response.status))
                detail = str(data.get('msg', 'request rejected'))
                # Trade endpoints wrap per-order rejections in code=1/2.
                # Preserve the actual sCode/sMsg instead of masking them with
                # "All operations failed". Never override an HTTP failure.
                if response.status < 400 and code in {'0', '1', '2'} and order_errors:
                    code = str(order_errors[0]['sCode'])
                    detail = str(order_errors[0].get('sMsg') or detail)
                # 5xx/timeouts remain uncertain. Exchange business rejections are
                # definitive unless explicitly transient/ambiguous.
                status = response.status if response.status >= 400 else 408 if code == '50004' else 400
                if response.status < 400 and code in {'51603', '51400'}:
                    status = 404
                raise OKXError(status, code, detail)
            return rows

    async def validate_account(self):
        rows = await self._request('GET', '/api/v5/account/config')
        if not rows or rows[0].get('posMode') != 'net_mode':
            raise RuntimeError('OKX requires net_mode; change position mode before enabling')
        if str(rows[0].get('acctLv')) not in {'2', '3'}:
            raise RuntimeError('OKX requires Futures or Multi-currency margin account mode')

    async def get_contract(self, symbol):
        if symbol in self._contracts:
            return self._contracts[symbol]
        rows = await self._request('GET', '/api/v5/public/instruments',
                                   params={'instType': 'SWAP', 'instId': instrument(symbol)}, private=False)
        row = rows[0]
        if row.get('state') != 'live' or row.get('ctType') != 'linear' or row.get('settleCcy') != 'USDT':
            raise RuntimeError('OKX instrument is not an active USDT linear swap')
        lot = Decimal(row['lotSz'])
        ct_val = Decimal(row['ctVal']) * Decimal(row.get('ctMult') or '1')
        if lot <= 0 or ct_val <= 0:
            raise RuntimeError('invalid OKX contract units')
        self._lots[symbol] = lot
        maximum = int(Decimal(row.get('maxLmtSz') or '0') / lot)
        spec = ContractSpec(instrument(symbol), ct_val * lot, Decimal(row['tickSz']),
                            (Decimal(row['minSz'])/lot).to_integral_value(rounding=ROUND_CEILING),
                            Decimal(row.get('lever') or '0'), orders_limit=500, max_size=maximum)
        self._contracts[symbol] = spec
        return spec

    async def units(self, symbol, contracts):
        await self.get_contract(symbol)
        units = Decimal(str(contracts or '0')) / self._lots[symbol]
        if units != units.to_integral_value():
            raise RuntimeError('OKX quantity is not an exact number of lots')
        return int(units)

    async def get_account(self):
        rows = await self._request('GET', '/api/v5/account/balance', params={'ccy': 'USDT'})
        detail = next((r for r in rows[0].get('details', []) if r['ccy'] == 'USDT'), None)
        if detail is None:
            return {'currency': 'USDT', 'total': '0', 'available': '0', 'unrealised_pnl': '0'}
        return {'currency': 'USDT', 'total': detail['cashBal'],
                'available': detail.get('availEq') or detail.get('availBal') or '0',
                'unrealised_pnl': detail.get('upl') or '0'}

    async def get_closed_positions(self, symbol, since):
        rows, after, seen = [], None, set()
        lower = int(since * 1000) - 1000
        while True:
            params = {'instType': 'SWAP', 'instId': instrument(symbol),
                      'mgnMode': 'cross', 'limit': '100'}
            if after is not None:
                params['after'] = after
            page = await self._request('GET', '/api/v5/account/positions-history', params=params)
            for row in page:
                if row['instId'] != instrument(symbol) or row['mgnMode'] != 'cross':
                    raise RuntimeError('OKX position history instrument/margin mismatch')
                rows.append({'key': f"{row['posId']}:{row['cTime']}:{row['direction']}",
                    'symbol': symbol, 'side': row['direction'].upper(),
                    'opened_at': str(Decimal(row['cTime']) / 1000),
                    'closed_at': str(Decimal(row['uTime']) / 1000),
                    'net_pnl': row['realizedPnl'],
                    'closed_quantity': str(abs(await self.units(symbol, row['closeTotalPos']))),
                    'fully_closed': str(row['type']) in {'2', '3', '6'}})
            if len(page) < 100 or int(page[-1]['uTime']) < lower:
                return rows
            after = page[-1]['uTime']
            if after in seen:
                raise RuntimeError('OKX position history pagination did not advance')
            seen.add(after)

    async def transfer_profit(self, amount, client_id):
        if not self.live_trading:
            raise RuntimeError('OKX profit transfer blocked in dry-run')
        if not Decimal(amount).is_finite() or Decimal(amount) <= 0:
            raise ValueError('profit transfer amount must be positive')
        rows = await self._request('POST', '/api/v5/asset/transfer', body={
            'ccy': 'USDT', 'amt': amount, 'from': '18', 'to': '6', 'type': '0',
            'clientId': client_id})
        if not rows or not rows[0].get('transId'):
            raise RuntimeError('OKX transfer accepted without ID; discover using clientId')
        return str(rows[0]['transId'])

    async def get_profit_transfer(self, transfer_id, client_id):
        params = {'type': '0'}
        params['transId' if transfer_id else 'clientId'] = transfer_id or client_id
        rows = await self._request('GET', '/api/v5/asset/transfer-state', params=params)
        if not rows:
            return None
        row = rows[0]
        if (transfer_id and str(row['transId']) != str(transfer_id)
                or row.get('clientId') and row['clientId'] != client_id):
            raise RuntimeError('OKX profit transfer identity mismatch')
        return {'id': str(row['transId']), 'state': row['state'], 'currency': row['ccy'],
                'amount': row['amt'], 'correct_route': row['from'] == '18' and row['to'] == '6'
                    and row.get('type', '0') == '0' and not row.get('subAcct')}

    async def set_leverage(self, symbol, leverage, margin_mode='cross'):
        if margin_mode != 'cross':
            raise ValueError('OKX requires cross margin')
        return await self._request('POST', '/api/v5/account/set-leverage',
            body={'instId': instrument(symbol), 'lever': str(leverage), 'mgnMode': 'cross'})

    async def get_position(self, symbol):
        rows = await self._request('GET', '/api/v5/account/positions', params={'instId': instrument(symbol)})
        if not rows:
            return {'size': '0', 'entry_price': '0', 'mark_price': '0'}
        active = [r for r in rows if Decimal(r.get('pos') or '0') != 0]
        if not active:
            return {'size': '0', 'entry_price': '0', 'mark_price': rows[0].get('markPx') or '0'}
        if len(active) != 1 or active[0].get('posSide') != 'net' or active[0].get('mgnMode') != 'cross':
            raise RuntimeError('OKX position is not a single cross net position')
        row = active[0]
        return {'size': str(await self.units(symbol, row['pos'])), 'entry_price': row['avgPx'],
                'mark_price': row['markPx'], 'leverage': row.get('lever')}

    async def normalize_order(self, row):
        symbol = symbol_of(row['instId'])
        direction = 1 if row['side'] == 'buy' else -1
        quantity = abs(await self.units(symbol, row['sz']))
        filled = abs(await self.units(symbol, row.get('accFillSz') or '0'))
        status = 'open' if row['state'] in {'live', 'partially_filled'} else 'finished'
        return {'id': row['ordId'], 'id_string': row['ordId'], 'symbol': symbol,
                'text': 't-' + row.get('clOrdId', ''), 'size': direction * quantity,
                'left': direction * (quantity-filled), 'price': row.get('px') or '0',
                'status': status, 'finish_as': 'filled' if row['state'] == 'filled' else 'cancelled' if status == 'finished' else '',
                'reduce_only': row.get('reduceOnly', 'false') == 'true'}

    async def get_open_futures_orders(self, symbol):
        results, after, seen = [], None, set()
        while True:
            params = {'instType': 'SWAP', 'instId': instrument(symbol), 'limit': '100'}
            if after:
                params['after'] = after
            rows = await self._request('GET', '/api/v5/trade/orders-pending', params=params)
            results.extend([await self.normalize_order(row) for row in rows])
            if len(rows) < 100:
                return results
            after = rows[-1]['ordId']
            if after in seen:
                raise RuntimeError('OKX order pagination did not advance')
            seen.add(after)

    async def get_futures_order(self, order_id):
        client_id = order_id[2:] if order_id.startswith('t-') else None
        for symbol in ('BTCUSDT', 'ETHUSDT'):
            try:
                rows = await self._request('GET', '/api/v5/trade/order',
                    params={'instId': instrument(symbol), 'clOrdId' if client_id else 'ordId': client_id or order_id})
                if rows:
                    return await self.normalize_order(rows[0])
            except OKXError as exc:
                if exc.status != 404:
                    raise
        raise OKXError(404, 'ORDER_NOT_FOUND', order_id)

    async def create_futures_order(self, *, symbol, size, price, tif, text, reduce_only=False,
                                   close=False, margin_mode='cross', take_profit=None, stop_loss=None):
        await self.get_contract(symbol)
        if close:
            position = await self.get_position(symbol)
            size = -int(position['size'])
        if not size:
            raise ValueError('cannot submit a zero-size OKX order')
        client_id = text.removeprefix('t-')
        if not client_id.isalnum() or len(client_id) > 32:
            raise ValueError('invalid OKX client order identity')
        body = {'instId': instrument(symbol), 'tdMode': 'cross', 'posSide': 'net',
                'side': 'buy' if size > 0 else 'sell', 'sz': str(abs(size)*self._lots[symbol]),
                'ordType': 'market' if price == 0 else 'limit' if tif == 'gtc' else 'ioc',
                'clOrdId': client_id, 'reduceOnly': bool(reduce_only or close)}
        if price != 0:
            body['px'] = str(price)
        if take_profit or stop_loss:
            attached = {}
            if take_profit:
                attached.update(tpTriggerPx=str(take_profit), tpOrdPx='-1', tpTriggerPxType='mark')
            if stop_loss:
                attached.update(slTriggerPx=str(stop_loss), slOrdPx='-1', slTriggerPxType='mark')
            attached['attachAlgoClOrdId'] = 'a' + client_id
            body['attachAlgoOrds'] = [attached]
        rows = await self._request('POST', '/api/v5/trade/order', body=body)
        # Placement ACK is not fill confirmation. Query the accepted identity.
        try:
            return await self.get_futures_order(rows[0]['ordId'])
        except Exception as exc:
            raise OKXError(408, 'ACK_UNCONFIRMED', 'accepted order requires identity lookup') from exc

    async def cancel_futures_order(self, order_id):
        order = await self.get_futures_order(order_id)
        if order['status'] == 'finished':
            return order
        try:
            await self._request('POST', '/api/v5/trade/cancel-order',
                                body={'instId': instrument(order['symbol']), 'ordId': order_id})
        except OKXError as cancel_error:
            # A fill or another cancellation can finish the order between GET
            # and POST. Only a confirmed terminal snapshot settles that race.
            # Propagate lookup failures themselves: a timeout must not inherit
            # a cancellation's 404 and be mistaken for confirmed absence.
            order = await self.get_futures_order(order_id)
            if order['status'] == 'finished':
                return order
            if cancel_error.status == 404:
                raise OKXError(409, 'CANCEL_UNCONFIRMED',
                               'cancellation rejected but order remains open') from cancel_error
            raise
        # Cancellation ACK can precede the terminal order state.
        for _ in range(6):
            order = await self.get_futures_order(order_id)
            if order['status'] == 'finished':
                return order
            await asyncio.sleep(.1)
        raise RuntimeError('OKX cancellation not yet confirmed; journal retained')

    async def get_open_price_orders(self, symbol):
        results = []
        for kind in ('conditional', 'oco'):
            after, seen = None, set()
            while True:
                params = {'instId': instrument(symbol), 'ordType': kind, 'limit': '100'}
                if after:
                    params['after'] = after
                rows = await self._request('GET', '/api/v5/trade/orders-algo-pending', params=params)
                results.extend(dict(id=r['algoId'], instId=r['instId'], client_id=r.get('algoClOrdId',''),
                    trigger_kind='STOP' if r.get('slTriggerPx') else 'TP',
                    trigger_price=r.get('slTriggerPx') or r.get('tpTriggerPx'),
                    close_position=r.get('closeFraction') == '1',
                    position_direction=1 if r.get('side') == 'sell' else -1 if r.get('side') == 'buy' else 0)
                    for r in rows)
                if len(rows) < 100:
                    break
                after = rows[-1]['algoId']
                if after in seen:
                    raise RuntimeError('OKX algo pagination did not advance')
                seen.add(after)
        return results

    async def create_price_order(self, *, symbol, position_size, trigger_price, fraction,
                                  text, margin_mode, expiration, rule, trigger_kind=None):
        await self.get_contract(symbol)
        size = abs(int(position_size))
        qty = size if fraction >= 1 else max(1, int(size*fraction))
        body = {'instId': instrument(symbol), 'tdMode': 'cross', 'posSide': 'net',
                'side': 'sell' if position_size > 0 else 'buy', 'ordType': 'conditional',
                'sz': str(qty*self._lots[symbol]), 'reduceOnly': True,
                'algoClOrdId': text.removeprefix('t-').replace('-', 'N'),
                'triggerPx': str(trigger_price)}
        # STOP vs TP is carried explicitly by the executor; direction alone is
        # insufficient if the mark crosses a requested trigger during the call.
        kind = ('tp' if trigger_kind == 'TP' else 'sl') if trigger_kind else (
            'tp' if (position_size > 0 and rule == 1) or (position_size < 0 and rule == 2) else 'sl')
        if kind == 'sl' and fraction >= 1:
            # Native position-close stop covers fills occurring after placement.
            # OKX requires either sz or closeFraction, never both.
            body.pop('sz')
            body['closeFraction'] = '1'
        body.pop('triggerPx')
        body.update({kind+'TriggerPx': str(trigger_price), kind+'OrdPx': '-1', kind+'TriggerPxType': 'mark'})
        rows = await self._request('POST', '/api/v5/trade/order-algo', body=body)
        return {'id': rows[0]['algoId']}

    async def find_price_order(self, symbol, text):
        client_id = text.removeprefix('t-')
        for row in await self.get_open_price_orders(symbol):
            if row.get('client_id') == client_id:
                return row
        raise OKXError(408, 'TRIGGER_UNCONFIRMED', 'uncertain trigger may have fired; review required')

    async def cancel_price_order(self, order_id):
        for symbol in ('BTCUSDT', 'ETHUSDT'):
            rows = await self.get_open_price_orders(symbol)
            row = next((r for r in rows if r['id'] == str(order_id)), None)
            if row:
                await self._request('POST', '/api/v5/trade/cancel-algos',
                    body=[{'instId': instrument(symbol), 'algoId': str(order_id)}])
                # Only confirm removal, never treat an ACK as cancellation.
                for _ in range(6):
                    if not any(r['id'] == str(order_id) for r in await self.get_open_price_orders(symbol)):
                        return
                    await asyncio.sleep(.1)
                raise RuntimeError('OKX algo cancellation not confirmed')
        raise OKXError(404, 'ORDER_NOT_FOUND', str(order_id))

    async def cancel_attached_protection(self, symbol, entry_ids):
        owners = {'a' + local_id for local_id in entry_ids}
        for order in await self.get_open_price_orders(symbol):
            if order.get('client_id') in owners:
                await self.cancel_price_order(order['id'])

