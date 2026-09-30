from __future__ import annotations

import json
import unittest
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
        with self.assertLogs("live.gateio_client", level="INFO") as captured:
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
        with self.assertLogs("live.gateio_client", level="INFO") as captured:
            with self.assertRaisesRegex(ValueError, "length 43; 2 is required"):
                await client.get_position("ETHUSDT")
        log = captured.output[0]
        self.assertIn("path=/futures/usdt/positions/ETH_USDT", log)
        self.assertIn("status=200 response_type=list", log)
        self.assertEqual(payload, json.loads(json.loads(log.split("body=", 1)[1])))
        self.assertNotIn("test-key", log)
        self.assertNotIn("test-secret", log)


if __name__ == "__main__":
    unittest.main()
