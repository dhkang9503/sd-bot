"""Minimal asynchronous Gate API v4 USDT futures client."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import time
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Mapping
from urllib.parse import urlencode

import aiohttp


LOGGER = logging.getLogger(__name__)


from .exchange import ContractSpec, ExchangeError
from .logging_setup import event


class GateIOError(ExchangeError):
    pass


def gate_contract(symbol: str) -> str:
    mapping = {"BTCUSDT": "BTC_USDT", "ETHUSDT": "ETH_USDT"}
    try:
        return mapping[symbol]
    except KeyError as exc:
        raise ValueError(f"unsupported Gate futures symbol: {symbol}") from exc


def _query_value(value: Any) -> str:
    if isinstance(value, bool):
        return str(value).lower()
    return str(value)


class GateIOClient:
    API_PREFIX = "/api/v4"

    def __init__(
        self,
        *,
        api_key: str | None,
        api_secret: str | None,
        host: str,
        settle: str = "usdt",
        live_trading: bool = False,
        timeout_seconds: int = 15,
    ):
        self.api_key = api_key
        self.api_secret = api_secret
        self.host = host.rstrip("/")
        self.settle = settle
        self.live_trading = live_trading
        self.timeout = aiohttp.ClientTimeout(total=timeout_seconds)
        self._session: aiohttp.ClientSession | None = None
        self._contracts: dict[str, ContractSpec] = {}
        self._rate_locks = {}
        self._rate_last = {}

    async def __aenter__(self) -> "GateIOClient":
        await self.open()
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.close()

    async def open(self) -> None:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(timeout=self.timeout)

    async def close(self) -> None:
        if self._session is not None and not self._session.closed:
            await self._session.close()

    def _sign(
        self, method: str, path: str, query_string: str, payload: str, timestamp: str
    ) -> Mapping[str, str]:
        if not self.api_key or not self.api_secret:
            raise RuntimeError("Gate API credentials are required for private requests")
        payload_hash = hashlib.sha512(payload.encode("utf-8")).hexdigest()
        sign_string = "\n".join(
            (method.upper(), self.API_PREFIX + path, query_string, payload_hash, timestamp)
        )
        signature = hmac.new(
            self.api_secret.encode("utf-8"),
            sign_string.encode("utf-8"),
            hashlib.sha512,
        ).hexdigest()
        return {"KEY": self.api_key, "Timestamp": timestamp, "SIGN": signature}

    async def _request(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        body: Mapping[str, Any] | None = None,
        private: bool = False,
    ) -> Any:
        # Per-endpoint private GET budget is 200/10s. Normalize order IDs
        # so an audit cannot bypass pacing by querying different orders.
        route = path
        if '/orders/' in route:
            route = route.split('/orders/')[0] + '/orders/{id}'
        if '/positions/' in route:
            route = route.split('/positions/')[0] + '/positions/{id}'
        key = method.upper() + route
        lock = self._rate_locks.setdefault(key, asyncio.Lock())
        async with lock:
            interval = .055 if method.upper() == 'GET' else .012
            delay = interval - (time.monotonic() - self._rate_last.get(key, 0))
            if delay > 0:
                await asyncio.sleep(delay)
            self._rate_last[key] = time.monotonic()
        started = time.monotonic()
        event('API_REQUEST', method=method, path=route, operation_id=(body or {}).get('text'),
              symbol=(body or {}).get('contract'), size=(body or {}).get('size'), price=(body or {}).get('price'))
        await self.open()
        assert self._session is not None

        items = [] if not params else [(key, _query_value(value)) for key, value in params.items()]
        query_string = urlencode(items)
        payload = "" if body is None else json.dumps(body, separators=(",", ":"))
        headers = {"Accept": "application/json", "Content-Type": "application/json"}
        if private:
            timestamp = str(int(time.time()))
            headers.update(self._sign(method, path, query_string, payload, timestamp))

        url = self.host + self.API_PREFIX + path
        if query_string:
            url += "?" + query_string
        async with self._session.request(
            method.upper(), url, headers=headers, data=payload or None
        ) as response:
            raw = await response.text()
            data: Any
            try:
                data = json.loads(raw) if raw else None
            except json.JSONDecodeError:
                data = raw
            if method.upper() == "GET" and path.startswith(
                f"/futures/{self.settle}/positions/"
            ):
                LOGGER.debug(
                    "Gate position response method=%s path=%s status=%s response_type=%s body=%s",
                    method.upper(),
                    path,
                    response.status,
                    type(data).__name__,
                    json.dumps(raw, ensure_ascii=False),
                )
            if method.upper() == 'GET' and '/positions/' in path and not isinstance(data, dict):
                LOGGER.error('unexpected position response type=%s body=%s', type(data).__name__, raw)
            event("API_RESPONSE", method=method, path=route, status=response.status,
                  elapsed_ms=(time.monotonic()-started)*1000,
                  error_code=data.get("label") if isinstance(data, dict) else None)
            if response.status >= 400:
                label = data.get("label", "UNKNOWN") if isinstance(data, dict) else "UNKNOWN"
                detail = data.get("message", raw) if isinstance(data, dict) else raw
                raise GateIOError(response.status, str(label), str(detail))
            return data

    def _require_live(self) -> None:
        if not self.live_trading:
            raise RuntimeError("Gate mutation blocked because GATE_LIVE_TRADING is false")

    async def get_contract(self, symbol: str) -> ContractSpec:
        contract = gate_contract(symbol)
        if contract in self._contracts:
            return self._contracts[contract]
        data = await self._request(
            "GET", f"/futures/{self.settle}/contracts/{contract}"
        )
        spec = ContractSpec(
            contract=contract,
            quanto_multiplier=Decimal(str(data["quanto_multiplier"])),
            price_step=Decimal(str(data["order_price_round"])),
            min_size=Decimal(str(data.get("order_size_min", "1"))),
            max_leverage=Decimal(str(data.get("leverage_max", "0"))),
            orders_limit=int(data.get("orders_limit", 0)),
            max_size=int(data.get("order_size_max", 0)),
        )
        self._contracts[contract] = spec
        return spec

    async def set_leverage(
        self, symbol: str, leverage: int, margin_mode: str = "cross"
    ) -> Any:
        self._require_live()
        contract = gate_contract(symbol)
        return await self._request(
            "POST",
            f"/futures/{self.settle}/positions/{contract}/set_leverage",
            params={"leverage": leverage, "margin_mode": margin_mode},
            private=True,
        )

    async def get_position(self, symbol: str) -> dict[str, Any]:
        contract = gate_contract(symbol)
        try:
            data = await self._request(
                "GET",
                f"/futures/{self.settle}/positions/{contract}",
                private=True,
            )
            return dict(data)
        except GateIOError as exc:
            if exc.status == 404 or exc.label in {"POSITION_NOT_FOUND", "POSITION_EMPTY"}:
                return {
                    "contract": contract,
                    "size": "0",
                    "entry_price": "0",
                    "mark_price": "0",
                }
            raise

    async def get_account(self) -> dict[str, Any]:
        data = await self._request(
            "GET",
            f"/futures/{self.settle}/accounts",
            private=True,
        )
        return dict(data)

    async def get_close_taker_rate(self, symbol: str) -> Decimal:
        contract = gate_contract(symbol)
        rates = await self._request('GET', f'/futures/{self.settle}/fee',
                                    params={'contract': contract}, private=True)
        return Decimal(str(rates[contract]['taker_fee']))

    async def get_close_quote(self, symbol: str, *, long: bool) -> Decimal:
        contract = gate_contract(symbol)
        book = await self._request('GET', f'/futures/{self.settle}/order_book',
                                   params={'contract': contract, 'limit': 1})
        return Decimal(str(book['bids' if long else 'asks'][0]['p']))

    async def get_closed_positions(self, symbol: str, since: float) -> list[dict[str, Any]]:
        rows, offset = [], 0
        while True:
            page = await self._request('GET', f'/futures/{self.settle}/position_close',
                params={'contract': gate_contract(symbol), 'from': max(0, int(since) - 1),
                        'to': int(time.time()), 'limit': 100, 'offset': offset}, private=True)
            if not isinstance(page, list):
                raise RuntimeError('Gate position history is not a list')
            for row in page:
                if row['contract'] != gate_contract(symbol):
                    raise RuntimeError('Gate position history contract mismatch')
                # pnl is the total; pnl_pnl is price-only P/L. Do not subtract
                # the fee and funding components from pnl a second time.
                rows.append({'key': f"{row['contract']}:{row['side']}:{row['first_open_time']}",
                    'symbol': symbol, 'side': row['side'].upper(),
                    'opened_at': str(row['first_open_time']), 'closed_at': str(row['time']),
                    'net_pnl': row['pnl'], 'closed_quantity': str(abs(Decimal(row['accum_size']))),
                    'fully_closed': True})
            if len(page) < 100:
                return rows
            if offset and page == previous:
                raise RuntimeError('Gate position history pagination did not advance')
            previous, offset = page, offset + 100

    async def transfer_profit(self, amount: str, client_id: str) -> str:
        self._require_live()
        if self.settle != 'usdt' or not Decimal(amount).is_finite() or Decimal(amount) <= 0:
            raise ValueError('profit transfer requires a positive USDT amount')
        # This endpoint has no client transfer ID. Persist submitting before
        # calling it and never repeat a POST with an unknown result.
        row = await self._request('POST', '/wallet/transfers', private=True,
            body={'currency': 'USDT', 'from': 'futures', 'to': 'spot',
                  'settle': 'usdt', 'amount': amount})
        if not isinstance(row, dict) or not row.get('tx_id'):
            raise RuntimeError('Gate transfer accepted without a transaction ID; review required')
        return str(row['tx_id'])

    async def get_profit_transfer(self, transfer_id: str | None, client_id: str):
        if not transfer_id:
            raise RuntimeError('Gate transfer result unknown without tx_id; review required, POST will not be retried')
        row = await self._request('GET', '/wallet/transfers',
                                  params={'tx_id': transfer_id}, private=True)
        if str(row['tx_id']) != str(transfer_id):
            raise RuntimeError('Gate transfer transaction ID mismatch')
        # Gate returns settlement currency as "USDT" in production, although
        # requests and documentation examples use "usdt". Normalize identifiers
        # only; missing or different currencies/routes must still fail validation.
        def token(key):
            value = row.get(key)
            return value.strip().lower() if isinstance(value, str) else ''
        details = {key: row.get(key) for key in (
            'tx_id', 'status', 'currency', 'amount', 'from_account', 'to_account', 'settle')}
        event('PROFIT_TRANSFER_STATUS', transfer=details)
        return {'id': str(row['tx_id']), 'state': token('status'),
                'currency': token('currency').upper(), 'amount': row['amount'],
                'correct_route': token('from_account') == 'futures'
                    and token('to_account') == 'spot' and token('settle') == 'usdt',
                'details': details}

    async def get_open_futures_orders(self, symbol: str) -> list[dict[str, Any]]:
        orders: dict[str, dict[str, Any]] = {}
        last_id = None
        while True:
            params: dict[str, Any] = {
                "contract": gate_contract(symbol), "status": "open", "limit": 100,
            }
            if last_id is not None:
                params["last_id"] = last_id
            data = await self._request(
                "GET", f"/futures/{self.settle}/orders", params=params, private=True,
            )
            if not isinstance(data, list):
                raise RuntimeError("Gate open futures orders response is not a list")
            for order in data:
                key = str(order.get("id_string") or order.get("id") or "")
                if not key:
                    raise RuntimeError("Gate futures order has no id")
                orders[key] = dict(order)
            if len(data) < 100:
                return list(orders.values())
            next_id = str(data[-1].get("id_string") or data[-1]["id"])
            if next_id == last_id:
                raise RuntimeError("Gate futures pagination did not advance")
            last_id = next_id

    async def get_futures_order(self, order_id: str) -> dict[str, Any]:
        data = await self._request(
            "GET", f"/futures/{self.settle}/orders/{order_id}", private=True,
        )
        if not isinstance(data, dict):
            raise RuntimeError("Gate futures order response is not an object")
        return dict(data)

    async def has_entry_order_fills(self, symbol: str, order_id: str) -> bool:
        # The order lookup drops fully unfilled cancellations; personal trade
        # history independently confirms whether the exact order ever traded.
        rows = await self._request('GET', f'/futures/{self.settle}/my_trades',
                                  params={'contract': gate_contract(symbol), 'order': order_id, 'limit': 1},
                                  private=True)
        if not isinstance(rows, list):
            raise RuntimeError('Gate order trades response is not a list')
        return bool(rows)

    async def get_open_price_orders(self, symbol: str) -> list[dict[str, Any]]:
        data = await self._request(
            "GET",
            f"/futures/{self.settle}/price_orders",
            params={
                "contract": gate_contract(symbol),
                "status": "open",
                "limit": 100,
            },
            private=True,
        )
        if not isinstance(data, list):
            raise RuntimeError("Gate open price orders response is not a list")
        result = []
        for order in data:
            row = dict(order)
            initial, trigger = row.get('initial', {}), row.get('trigger', {})
            direction = 1 if 'long' in row.get('order_type', '') else -1 if 'short' in row.get('order_type', '') else 0
            if direction and trigger.get('price') is not None:
                row.update(trigger_price=str(trigger['price']), position_direction=direction,
                    trigger_kind='STOP' if trigger.get('rule') == (2 if direction > 0 else 1) else 'TP',
                    close_position=bool(initial.get('close') or initial.get('is_close')
                                        or initial.get('size') in (0, '0')))
            result.append(row)
        return result

    async def create_futures_order(
        self,
        *,
        symbol: str,
        size: int,
        price: Decimal,
        tif: str,
        text: str,
        reduce_only: bool = False,
        close: bool = False,
        margin_mode: str = "cross",
        take_profit: Decimal | None = None,
        stop_loss: Decimal | None = None,
    ) -> dict[str, Any]:
        self._require_live()
        body: dict[str, Any] = {
            "contract": gate_contract(symbol),
            "size": str(size),
            "price": str(price),
            "tif": tif,
            "text": text,
            "reduce_only": reduce_only,
            "pos_margin_mode": margin_mode,
        }
        if close:
            body["close"] = True
        if take_profit is not None:
            body["tpsl_tp_trigger_price"] = str(take_profit)
        if stop_loss is not None:
            body["tpsl_sl_trigger_price"] = str(stop_loss)
        data = await self._request(
            "POST",
            f"/futures/{self.settle}/orders",
            body=body,
            private=True,
        )
        return dict(data)

    async def cancel_futures_order(self, order_id: str) -> Any:
        self._require_live()
        return await self._request(
            "DELETE",
            f"/futures/{self.settle}/orders/{order_id}",
            private=True,
        )

    async def create_price_order(
        self,
        *,
        symbol: str,
        position_size: Decimal,
        trigger_price: Decimal,
        fraction: Decimal,
        text: str,
        margin_mode: str,
        expiration: int,
        rule: int,
        trigger_kind: str | None = None,
    ) -> dict[str, Any]:
        self._require_live()
        full_close = fraction >= Decimal("1")
        if full_close:
            size = 0
        else:
            quantity = max(Decimal("1"), abs(position_size) * fraction)
            integer_quantity = int(quantity)
            size = -integer_quantity if position_size > 0 else integer_quantity
        side = "long" if position_size > 0 else "short"
        initial: dict[str, Any] = {
            "contract": gate_contract(symbol),
            "size": size,
            "price": "0",
            "tif": "ioc",
            "text": text,
            "reduce_only": True,
        }
        if full_close:
            initial["close"] = True
        body = {
            "initial": initial,
            "trigger": {
                "strategy_type": 0,
                "price_type": 1,
                "price": str(trigger_price),
                "rule": rule,
                "expiration": expiration,
            },
            # The two `close-*-order` values are read-only types generated for
            # TP/SL attached to a normal order. Position triggers must use the
            # writable plan-close type.
            "order_type": f"plan-close-{side}-position",
            "pos_margin_mode": margin_mode,
        }
        data = await self._request(
            "POST",
            f"/futures/{self.settle}/price_orders",
            body=body,
            private=True,
        )
        return dict(data)

    async def find_price_order(self, symbol: str, text: str) -> dict[str, Any]:
        for row in await self.get_open_price_orders(symbol):
            if (row.get('initial') or {}).get('text') == text:
                return row
        # Missing after an uncertain POST may mean it already triggered. Never
        # recreate an order based only on its absence from the open list.
        raise GateIOError(408, 'TRIGGER_UNCONFIRMED', 'uncertain trigger is not in open orders; review required')

    async def cancel_price_order(self, order_id: str) -> Any:
        self._require_live()
        path = f'/futures/{self.settle}/price_orders/{order_id}'
        try:
            return await self._request('DELETE', path, private=True)
        except GateIOError as exc:
            if exc.label != 'AUTO_ORDER_NOT_FOUND':
                raise
            try:
                order = await self._request('GET', path, private=True)
            except GateIOError:
                # Missing history is not positive confirmation that this
                # trigger is terminal. Preserve the original cancellation error.
                raise exc from None
            if (not isinstance(order, dict) or order.get('status') != 'finished'
                    or str(order.get('id_string') or order.get('id')) != order_id):
                raise
            event('GATE_TRIGGER_ALREADY_FINISHED', order_id=order_id, finish_as=order.get('finish_as'))
            return order

