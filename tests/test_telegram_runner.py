from __future__ import annotations

import unittest
from unittest.mock import AsyncMock

from live.telegram_runner import (
    TelegramSessionUnauthorizedError,
    TelegramTradingRunner,
)


class TelegramRunnerAuthenticationTests(unittest.IsolatedAsyncioTestCase):
    def make_runner(self, *, authorized: bool) -> TelegramTradingRunner:
        runner = object.__new__(TelegramTradingRunner)
        runner.chat_id = -1003858255303
        runner.client = AsyncMock()
        runner.client.is_user_authorized.return_value = authorized
        return runner

    async def test_service_does_not_prompt_when_session_is_unauthorized(self) -> None:
        runner = self.make_runner(authorized=False)

        with self.assertRaisesRegex(
            TelegramSessionUnauthorizedError, "live.telegram_auth"
        ):
            await runner.run()

        runner.client.connect.assert_awaited_once_with()
        runner.client.run_until_disconnected.assert_not_awaited()

    async def test_authorized_session_starts_listener(self) -> None:
        runner = self.make_runner(authorized=True)

        await runner.run()

        runner.client.connect.assert_awaited_once_with()
        runner.client.run_until_disconnected.assert_awaited_once_with()


if __name__ == "__main__":
    unittest.main()
