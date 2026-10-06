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
    entry_first_order_weight_pct: Decimal = Decimal("25")

    @classmethod
    def from_env(cls) -> "Settings":
        live_trading = _bool("GATE_LIVE_TRADING", False)
        dedicated_account = _bool("GATE_DEDICATED_ACCOUNT", False)
        api_key = os.getenv("GATE_API_KEY")
        api_secret = os.getenv("GATE_API_SECRET")
        margin_reserve_pct = _decimal("MARGIN_RESERVE_PCT", "4")
        max_leverage = _int("MAX_LEVERAGE", 20)
        grid_points = _int("ENTRY_GRID_POINTS", 4)
        first_order_weight_pct = _decimal("ENTRY_FIRST_ORDER_WEIGHT_PCT", "25")
        margin_mode = os.getenv("GATE_MARGIN_MODE", "cross").strip().lower()

        if margin_reserve_pct < 0 or margin_reserve_pct >= 100:
            raise ValueError("MARGIN_RESERVE_PCT must be at least 0 and below 100")
        if max_leverage <= 0:
            raise ValueError("MAX_LEVERAGE must be positive")
        if grid_points <= 0:
            raise ValueError("ENTRY_GRID_POINTS must be positive")
        if not first_order_weight_pct.is_finite() or not 0 <= first_order_weight_pct <= 100:
            raise ValueError("ENTRY_FIRST_ORDER_WEIGHT_PCT must be between 0 and 100")
        if margin_mode != "cross":
            raise ValueError("this bot requires GATE_MARGIN_MODE=cross")
        if live_trading:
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
            entry_first_order_weight_pct=first_order_weight_pct,
            duplicate_action_window_seconds=_int(
                "DUPLICATE_ACTION_WINDOW_SECONDS", 30
            ),
            trigger_expiration_seconds=_int(
                "TRIGGER_EXPIRATION_SECONDS", 604800
            ),
            state_file=Path(os.getenv("TRADING_STATE_FILE", str(state_default))),
            log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
        )
