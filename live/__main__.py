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
    from contextlib import suppress
    from .dispatcher import ActionDispatcher
    from .okx_client import OKXClient
    from .logging_setup import configure_logging, event, exchange_context
    from .runtime import recover_exchanges, heartbeat

    settings = Settings.from_env()
    root = logging.getLogger()
    prior_handlers, prior_level = root.handlers[:], root.level
    listener = configure_logging(settings.log_level)
    logging.getLogger("telethon.client.updates").addFilter(_QuietTelethonDifference())
    states, gateways, executors = {}, {}, {}
    # Preserve the existing Gate path: no migration of live ownership records.
    receipt_state = StateStore(settings.state_file)
    dispatcher = runner = health_task = None
    try:
        if settings.gate_enabled:
            states['GATE'] = receipt_state if settings.gate_live_trading else StateStore(
                settings.state_file.with_name(settings.state_file.stem + '.dryrun.json'))
            gateways['GATE'] = GateIOClient(api_key=settings.gate_api_key,
                api_secret=settings.gate_api_secret, host=settings.gate_host,
                settle=settings.gate_settle, live_trading=settings.gate_live_trading)
        if settings.okx_enabled:
            if settings.okx_state_file.resolve() == settings.state_file.resolve():
                raise ValueError('Gate and OKX state paths must differ')
            okx_path = (settings.okx_state_file.with_name(settings.okx_state_file.stem + '.demo.json')
                        if settings.okx_demo else settings.okx_state_file)
            states['OKX'] = StateStore(okx_path if settings.okx_live_trading else
                okx_path.with_name(okx_path.stem + '.dryrun.json'))
            gateways['OKX'] = OKXClient(api_key=settings.okx_api_key, api_secret=settings.okx_api_secret,
                passphrase=settings.okx_passphrase, host=settings.okx_host,
                live_trading=settings.okx_live_trading, demo=settings.okx_demo)
        for name, gateway in gateways.items():
            executors[name] = ActionExecutor(gateway, states[name], ExecutionConfig(
                live_trading=settings.gate_live_trading if name == 'GATE' else settings.okx_live_trading,
                margin_reserve_pct=settings.margin_reserve_pct, max_leverage=settings.max_leverage,
                grid_points=settings.entry_grid_points if name == 'GATE' else settings.okx_grid_points,
                margin_mode='cross', duplicate_window_seconds=settings.duplicate_action_window_seconds,
                trigger_expiration_seconds=settings.trigger_expiration_seconds,
                order_headroom=settings.gate_order_headroom if name == 'GATE' else settings.okx_order_headroom,
                profit_transfer_enabled=(settings.gate_profit_transfer_enabled if name == 'GATE'
                                         else settings.okx_profit_transfer_enabled),
                profit_transfer_pct=settings.profit_transfer_pct,
                profit_transfer_basis='position' if name == 'GATE' else 'high_water'))
        dispatcher = ActionDispatcher(settings.queue_file, executors, receipt_state)
        runner = TelegramTradingRunner(api_id=settings.telegram_api_id, api_hash=settings.telegram_api_hash,
            session=settings.telegram_session, chat_id=settings.telegram_chat_id,
            executor=dispatcher, state=receipt_state)
        runner.signal_states = tuple(states.values())
        # Each worker bootstraps independently. An unavailable exchange retains
        # its durable queue and cannot prevent the other exchange from trading.
        await recover_exchanges(settings, dispatcher, runner)
        dispatcher.start()
        event('BOT_STARTED', exchanges=list(executors), gate_grid=settings.entry_grid_points,
              okx_grid=settings.okx_grid_points, reserve=settings.margin_reserve_pct,
              gate_profit_transfer=settings.gate_profit_transfer_enabled,
              okx_profit_transfer=settings.okx_profit_transfer_enabled,
              profit_transfer_pct=settings.profit_transfer_pct,
              profit_transfer_basis={name: executor.config.profit_transfer_basis
                                     for name, executor in executors.items()})
        health_task = asyncio.create_task(heartbeat(dispatcher, runner))
        await runner.run()
    finally:
        if runner:
            await runner.close()
        if health_task:
            health_task.cancel()
            with suppress(asyncio.CancelledError):
                await health_task
        if dispatcher:
            await dispatcher.close()
        for gateway in gateways.values():
            await gateway.close()
        for state in states.values():
            state.close()
        receipt_state.close()
        listener.stop()
        root.handlers[:] = prior_handlers
        root.setLevel(prior_level)


def main() -> None:
    try:
        asyncio.run(async_main())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()

