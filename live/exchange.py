"""Exchange-neutral contract units and transport errors."""
from dataclasses import dataclass
from decimal import Decimal


class ExchangeError(RuntimeError):
    def __init__(self, status: int, label: str, detail: str):
        super().__init__(f"Exchange API error {status} {label}: {detail}")
        self.status, self.label, self.detail = status, label, detail


@dataclass(frozen=True)
class ContractSpec:
    # One internal unit is one exchange lot. Adapters convert this to contracts.
    contract: str
    quanto_multiplier: Decimal
    price_step: Decimal
    min_size: Decimal
    max_leverage: Decimal
    orders_limit: int = 0
    min_notional: Decimal = Decimal("0")
    max_size: int = 0
