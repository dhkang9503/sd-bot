"""Run with: python -m live"""

from __future__ import annotations

import asyncio
import logging
from decimal import Decimal

from .action_executor import ActionExecutor, ExecutionConfig
from .config import PROJECT_ROOT, Settings
from .gateio_client import GateIOClient
from .recovery import recover_startup_message
from .state_store import StateStore
from .telegram_runner import TelegramTradingRunner


class _QuietTelethonDifference(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        if record.levelno != logging.INFO:
            return True
        message = record.getMessage()
        return not (
            message == "Got difference for account updates"
            or (message.startswith("Got difference for channel ") and message.endswith(" updates"))
        )


async def log_startup_account(
    settings: Settings, gateway: GateIOClient, logger: logging.Logger
) -> None:
    if not settings.gate_api_key or not settings.gate_api_secret:
        logger.warning(
            "Gate account snapshot skipped: GATE_API_KEY/GATE_API_SECRET not configured"
        )
        return

    try:
        account = await gateway.get_account()
        total = Decimal(str(account.get("total") or "0"))
        available = Decimal(str(account.get("available") or "0"))
        unrealised_pnl = Decimal(str(account.get("unrealised_pnl") or "0"))
        reserve = total * settings.margin_reserve_pct / Decimal("100")
        usable = total - reserve
        logger.warning(
            "Gate futures account currency=%s total=%s available=%s "
            "unrealised_pnl=%s reserve=%s usable_capital=%s",
            account.get("currency", settings.gate_settle.upper()),
            total,
            available,
            unrealised_pnl,
            reserve,
            usable,
        )
    except Exception:
        if settings.gate_live_trading:
            raise
        logger.exception("Gate account snapshot failed; continuing in DRY-RUN mode")


async def async_main() -> None:
    settings = Settings.from_env()
    logging.basicConfig(
        level=getattr(logging, settings.log_level, logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    logging.getLogger("telethon.client.updates").addFilter(_QuietTelethonDifference())
    logger = logging.getLogger(__name__)
    logger.warning(
        "starting trading listener mode=%s chat_id=%s "
        "reserve=%s%% max_leverage=%sx margin_mode=%s grid_points=%s first_order_weight=%s%%",
        "LIVE" if settings.gate_live_trading else "DRY-RUN",
        settings.telegram_chat_id,
        settings.margin_reserve_pct,
        settings.max_leverage,
        settings.gate_margin_mode,
        settings.entry_grid_points,
        settings.entry_first_order_weight_pct,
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
            margin_reserve_pct=settings.margin_reserve_pct,
            max_leverage=settings.max_leverage,
            grid_points=settings.entry_grid_points,
            first_order_weight_pct=settings.entry_first_order_weight_pct,
            margin_mode=settings.gate_margin_mode,
            duplicate_window_seconds=settings.duplicate_action_window_seconds,
            trigger_expiration_seconds=settings.trigger_expiration_seconds,
        ),
    )
    runner = TelegramTradingRunner(
        api_id=settings.telegram_api_id,
        api_hash=settings.telegram_api_hash,
        session=settings.telegram_session,
        chat_id=settings.telegram_chat_id,
        executor=executor,
        state=state,
    )
    try:
        await log_startup_account(settings, gateway, logger)
        await executor.resume_market_exits()
        await executor.resume_entry_amendments()
        await recover_startup_message(
            PROJECT_ROOT / "recover_msg.txt", executor,
            load_recent_messages=runner.recent_messages,
        )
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
