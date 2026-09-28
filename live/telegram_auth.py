"""Interactively create the Telethon user session used by the systemd service."""

from __future__ import annotations

import asyncio
from pathlib import Path

from telethon import TelegramClient

from .config import Settings


async def authenticate() -> None:
    settings = Settings.from_env()
    settings.telegram_session.parent.mkdir(parents=True, exist_ok=True)
    client = TelegramClient(
        str(settings.telegram_session),
        settings.telegram_api_id,
        settings.telegram_api_hash,
    )
    try:
        await client.start(phone=settings.telegram_phone)
        account = await client.get_me()
        session_file = Path(str(settings.telegram_session))
        if session_file.suffix != ".session":
            session_file = Path(f"{session_file}.session")
        print(
            "Telegram session authorized "
            f"user_id={account.id} session={session_file}"
        )
    finally:
        await client.disconnect()


def main() -> None:
    asyncio.run(authenticate())


if __name__ == "__main__":
    main()
