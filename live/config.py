"""Environment-backed configuration for the live trading bot."""

from __future__ import annotations

import os
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path

from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")


def _bool(name: str, default: bool = False) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"{name} must be true or false")


def _int(name: str, default: int) -> int:
    try:
        value = int(os.getenv(name, str(default)))
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer") from exc
    return value


def _decimal(name: str, default: str) -> Decimal:
    try:
        value = Decimal(os.getenv(name, default))
    except InvalidOperation as exc:
        raise ValueError(f"{name} must be a decimal number") from exc
    return value


def _required(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise ValueError(f"missing required environment variable: {name}")
    return value


@dataclass(frozen=True)
class Settings:
    telegram_api_id: int
    telegram_api_hash: str
    telegram_phone: str | None
    telegram_session: Path
    telegram_chat_id: int

    gate_api_key: str | None
    gate_api_secret: str | None
    gate_host: str
    gate_settle: str
    gate_live_trading: bool
    gate_dedicated_account: bool
    gate_margin_mode: str

    margin_reserve_pct: Decimal
    max_leverage: int
    entry_grid_points: int
    duplicate_action_window_seconds: int
    trigger_expiration_seconds: int
    state_file: Path
    log_level: str
    gate_enabled: bool = True
    okx_enabled: bool = False
    okx_api_key: str | None = None
    okx_api_secret: str | None = None
    okx_passphrase: str | None = None
    okx_host: str = 'https://www.okx.com'
    okx_demo: bool = True
    okx_live_trading: bool = False
    okx_grid_points: int = 95
    okx_state_file: Path = PROJECT_ROOT / 'live' / 'okx_state.json'
    queue_file: Path = PROJECT_ROOT / 'live' / 'execution_queue.sqlite3'
    gate_order_headroom: int = 0
    okx_order_headroom: int = 25
    gate_profit_transfer_enabled: bool = False
    okx_profit_transfer_enabled: bool = False
    profit_transfer_pct: Decimal = Decimal('50')

    @classmethod
    def from_env(cls) -> "Settings":
        live_trading = _bool("GATE_LIVE_TRADING", False)
        dedicated_account = _bool("GATE_DEDICATED_ACCOUNT", False)
        api_key = os.getenv("GATE_API_KEY")
        api_secret = os.getenv("GATE_API_SECRET")
        margin_reserve_pct = _decimal("MARGIN_RESERVE_PCT", "3")
        max_leverage = _int("MAX_LEVERAGE", 20)
        grid_points = _int("ENTRY_GRID_POINTS", 20)
        gate_enabled = _bool('GATE_ENABLED', True)
        okx_enabled = _bool('OKX_ENABLED', False)
        okx_live = _bool('OKX_LIVE_TRADING', False)
        okx_points = _int('OKX_ENTRY_GRID_POINTS', 95)
        okx_headroom = _int('OKX_ORDER_HEADROOM', 25)
        gate_headroom = _int('GATE_ORDER_HEADROOM', 0)
        profit_transfer_pct = _decimal('PROFIT_TRANSFER_PCT', '50')
        if not profit_transfer_pct.is_finite() or not 0 < profit_transfer_pct <= 100:
            raise ValueError('PROFIT_TRANSFER_PCT must be above 0 and at most 100')
        if _bool('GATE_PROFIT_TRANSFER_ENABLED') and os.getenv('GATE_SETTLE', 'usdt').lower() != 'usdt':
            raise ValueError('Gate profit transfers require GATE_SETTLE=usdt')
        grid_points = _int('GATE_ENTRY_GRID_POINTS', grid_points)
        if not gate_enabled and not okx_enabled:
            raise ValueError('at least one exchange must be enabled')
        if okx_points <= 0 or not 0 <= okx_headroom < 500 or gate_headroom < 0:
            raise ValueError('invalid exchange grid or order headroom')
        if okx_enabled and not all(os.getenv(k) for k in ('OKX_API_KEY', 'OKX_API_SECRET', 'OKX_PASSPHRASE')):
            raise ValueError('OKX credentials are required when OKX_ENABLED=true')
        if okx_enabled and okx_live and not _bool('OKX_DEDICATED_ACCOUNT', False):
            raise ValueError('OKX_DEDICATED_ACCOUNT=true is required for live trading')
        margin_mode = os.getenv("GATE_MARGIN_MODE", "cross").strip().lower()

        if not margin_reserve_pct.is_finite() or margin_reserve_pct < 0 or margin_reserve_pct >= 100:
            raise ValueError("MARGIN_RESERVE_PCT must be at least 0 and below 100")
        if max_leverage <= 0:
            raise ValueError("MAX_LEVERAGE must be positive")
        if grid_points <= 0:
            raise ValueError("ENTRY_GRID_POINTS must be positive")
        if margin_mode != "cross":
            raise ValueError("this bot requires GATE_MARGIN_MODE=cross")
        if live_trading and gate_enabled:
            if not api_key or not api_secret:
                raise ValueError(
                    "GATE_API_KEY and GATE_API_SECRET are required for live trading"
                )
            if not dedicated_account:
                raise ValueError(
                    "GATE_DEDICATED_ACCOUNT=true is required because Gate futures "
                    "positions can merge bot and manual trades"
                )

        session_default = PROJECT_ROOT / "data" / "telegram_user"
        state_default = PROJECT_ROOT / "live" / "trading_state.json"
        return cls(
            telegram_api_id=int(_required("TELEGRAM_API_ID")),
            telegram_api_hash=_required("TELEGRAM_API_HASH"),
            telegram_phone=os.getenv("TELEGRAM_PHONE"),
            telegram_session=Path(os.getenv("TELEGRAM_SESSION", str(session_default))),
            # Use a bot-specific variable so an unrelated TELEGRAM_CHAT_ID in
            # the parent shell cannot silently route orders from another chat.
            telegram_chat_id=_int("TRADING_ROOM_CHAT_ID", -1003858255303),
            gate_api_key=api_key,
            gate_api_secret=api_secret,
            gate_host=os.getenv("GATE_API_HOST", "https://api.gateio.ws").rstrip("/"),
            gate_settle=os.getenv("GATE_SETTLE", "usdt").lower(),
            gate_live_trading=live_trading,
            gate_dedicated_account=dedicated_account,
            gate_margin_mode=margin_mode,
            margin_reserve_pct=margin_reserve_pct,
            max_leverage=max_leverage,
            entry_grid_points=grid_points,
            gate_enabled=gate_enabled, okx_enabled=okx_enabled,
            okx_api_key=os.getenv('OKX_API_KEY'), okx_api_secret=os.getenv('OKX_API_SECRET'),
            okx_passphrase=os.getenv('OKX_PASSPHRASE'), okx_host=os.getenv('OKX_API_HOST', 'https://www.okx.com').rstrip('/'),
            okx_demo=_bool('OKX_DEMO', True), okx_live_trading=okx_live,
            okx_grid_points=okx_points, okx_order_headroom=okx_headroom, gate_order_headroom=gate_headroom,
            gate_profit_transfer_enabled=_bool('GATE_PROFIT_TRANSFER_ENABLED'),
            okx_profit_transfer_enabled=_bool('OKX_PROFIT_TRANSFER_ENABLED'),
            profit_transfer_pct=profit_transfer_pct,
            okx_state_file=Path(os.getenv('OKX_STATE_FILE', str(PROJECT_ROOT / 'live' / 'okx_state.json'))),
            queue_file=Path(os.getenv('EXECUTION_QUEUE_FILE', str(PROJECT_ROOT / 'live' / 'execution_queue.sqlite3'))),
            duplicate_action_window_seconds=_int(
                "DUPLICATE_ACTION_WINDOW_SECONDS", 30
            ),
            trigger_expiration_seconds=_int(
                "TRIGGER_EXPIRATION_SECONDS", 604800
            ),
            state_file=Path(os.getenv("TRADING_STATE_FILE", str(state_default))),
            log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
        )

