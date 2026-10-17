from __future__ import annotations

import json
import unittest
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock

from live.gateio_client import GateIOClient


class GatePositionResponseLoggingTests(unittest.IsolatedAsyncioTestCase):
    def make_client(self, payload):
        client = GateIOClient(
            api_key="test-key", api_secret="test-secret",
            host="https://api.gateio.ws", live_trading=False,
        )
        response = MagicMock()
        response.status = 200
        response.text = AsyncMock(return_value=json.dumps(payload))
        context = MagicMock()
        context.__aenter__ = AsyncMock(return_value=response)
        context.__aexit__ = AsyncMock(return_value=False)
        session = MagicMock()
        session.closed = False
        session.request.return_value = context
        client._session = session
        return client

    async def test_dict_response_is_logged_and_returned(self):
        payload = {"contract": "BTC_USDT", "size": "10", "mode": "single"}
        client = self.make_client(payload)
        with self.assertLogs("live.gateio_client", level="DEBUG") as captured:
            result = await client.get_position("BTCUSDT")
        self.assertEqual(payload, result)
        log = captured.output[0]
        self.assertIn("path=/futures/usdt/positions/BTC_USDT", log)
        self.assertIn("status=200 response_type=dict", log)
        self.assertEqual(json.dumps(payload), json.loads(log.split("body=", 1)[1]))
        self.assertNotIn("test-key", log)
        self.assertNotIn("test-secret", log)

    async def test_list_response_is_logged_before_conversion_error(self):
        position = {"contract": "ETH_USDT", "size": "20", "mode": "dual_long"}
        position.update({f"field_{i}": str(i) for i in range(40)})
        self.assertEqual(43, len(position))
        payload = [position]
        client = self.make_client(payload)
        with self.assertLogs("live.gateio_client", level="DEBUG") as captured:
            with self.assertRaisesRegex(ValueError, "length 43; 2 is required"):
                await client.get_position("ETHUSDT")
        log = captured.output[0]
        self.assertIn("path=/futures/usdt/positions/ETH_USDT", log)
        self.assertIn("status=200 response_type=list", log)
        self.assertEqual(payload, json.loads(json.loads(log.split("body=", 1)[1])))
        self.assertNotIn("test-key", log)
        self.assertNotIn("test-secret", log)


class GateCrossMarginRequestTests(unittest.IsolatedAsyncioTestCase):
    def make_client(self) -> GateIOClient:
        client = GateIOClient(
            api_key="test-key",
            api_secret="test-secret",
            host="https://api.gateio.ws",
            live_trading=True,
        )
        client._request = AsyncMock(return_value={"id": "1"})
        return client

    async def test_set_leverage_defaults_to_cross(self) -> None:
        client = self.make_client()

        await client.set_leverage("BTCUSDT", 10)

        client._request.assert_awaited_once_with(
            "POST",
            "/futures/usdt/positions/BTC_USDT/set_leverage",
            params={"leverage": 10, "margin_mode": "cross"},
            private=True,
        )

    async def test_futures_order_defaults_to_cross(self) -> None:
        client = self.make_client()

        await client.create_futures_order(
            symbol="BTCUSDT",
            size=1,
            price=Decimal("80000"),
            tif="gtc",
            text="t-test",
        )

        body = client._request.await_args.kwargs["body"]
        self.assertEqual("cross", body["pos_margin_mode"])


class GateEntryOrderQueryTests(unittest.IsolatedAsyncioTestCase):
    def client(self):
        return GateIOClient(api_key="test", api_secret="test", host="https://example.invalid")

    async def test_open_orders_follow_last_id_beyond_100_records(self):
        client = self.client()
        batches = [[{"id": str(i)} for i in range(start, start+100)] for start in (1, 101)]
        client._request = AsyncMock(side_effect=[*batches, [{"id": "201"}]])
        result = await client.get_open_futures_orders("BTCUSDT")
        self.assertEqual(201, len(result))
        self.assertEqual([None, "100", "200"],
                         [call.kwargs["params"].get("last_id") for call in client._request.await_args_list])

    async def test_open_orders_reject_stuck_pagination(self):
        client = self.client()
        client._request = AsyncMock(return_value=[{"id": str(i)} for i in range(100)])
        with self.assertRaisesRegex(RuntimeError, "pagination did not advance"):
            await client.get_open_futures_orders("BTCUSDT")

    async def test_order_detail_uses_read_only_id_or_client_text_lookup(self):
        client = self.client()
        client._request = AsyncMock(return_value={"id": "123", "size": "10", "left": "5"})
        await client.get_futures_order("t-sdatest")
        client._request.assert_awaited_once_with(
            "GET", "/futures/usdt/orders/t-sdatest", private=True,
        )

if __name__ == "__main__":
    unittest.main()
