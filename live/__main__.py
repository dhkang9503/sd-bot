"""Run with: python -m live"""

from __future__ import annotations

import asyncio
import logging

from .action_executor import ActionExecutor, ExecutionConfig
from .config import Settings
from .gateio_client import GateIOClient
from .state_store import StateStore
from .telegram_runner import TelegramTradingRunner


async def async_main() -> None:
    settings = Settings.from_env()
    logging.basicConfig(
        level=getattr(logging, settings.log_level, logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    logger = logging.getLogger(__name__)
    logger.warning(
        "starting trading listener mode=%s chat_id=%s capital=%s USDT "
        "usable=%s USDT reserve=%s%% max_leverage=%sx",
        "LIVE" if settings.gate_live_trading else "DRY-RUN",
        settings.telegram_chat_id,
        settings.strategy_capital_usdt,
        settings.strategy_capital_usdt
        * (100 - settings.margin_reserve_pct)
        / 100,
        settings.margin_reserve_pct,
        settings.max_leverage,
    )

    state = StateStore(settings.state_file)
    gateway = GateIOClient(
        api_key=settings.gate_api_key,
        api_secret=settings.gate_api_secret,
        host=settings.gate_host,
        settle=settings.gate_settle,
        live_trading=settings.gate_live_trading,
    )
    executor = ActionExecutor(
        gateway,
        state,
        ExecutionConfig(
            live_trading=settings.gate_live_trading,
            capital_usdt=settings.strategy_capital_usdt,
            margin_reserve_pct=settings.margin_reserve_pct,
            max_leverage=settings.max_leverage,
            grid_points=settings.entry_grid_points,
            margin_mode=settings.gate_margin_mode,
            duplicate_window_seconds=settings.duplicate_action_window_seconds,
            trigger_expiration_seconds=settings.trigger_expiration_seconds,
        ),
    )
    runner = TelegramTradingRunner(
        api_id=settings.telegram_api_id,
        api_hash=settings.telegram_api_hash,
        phone=settings.telegram_phone,
        session=settings.telegram_session,
        chat_id=settings.telegram_chat_id,
        executor=executor,
        state=state,
    )
    try:
        await runner.run()
    finally:
        await runner.close()
        await gateway.close()
        state.close()


def main() -> None:
    try:
        asyncio.run(async_main())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
