"""Equal-notional grid planning shared by initial entries and amendments."""
from __future__ import annotations
import math
from decimal import Decimal
from fractions import Fraction
from typing import Any
from .logging_setup import event
from .trading_message_parser import Action, Side


def requests(action: Action, capital: Decimal, spec: Any, points: int) -> list[dict[str, Any]]:
    from .action_executor import _entry_grid_allocations, ExecutionRejected
    result = []
    for leg in action.entries:
        notional = Fraction(capital) * Fraction(leg.weight_pct) / 100 * action.leverage
        min_units = max(1, math.ceil(spec.min_size))
        highest = max(leg.low, leg.high)
        min_cost = max(Fraction(min_units * highest * spec.quanto_multiplier), Fraction(spec.min_notional))
        feasible = min(points, int(notional / min_cost)) if min_cost else points
        if leg.weight_pct == 0:
            continue
        if feasible < 1:
            raise ExecutionRejected(f'entry leg {leg.step} below minimum order size')
        # Recompute the WHOLE leg with fewer points, rather than silently dropping
        # under-sized orders and losing part of the allocated amount.
        allocations = _entry_grid_allocations(leg.low, leg.high, feasible, spec.price_step, action.side)
        event('ENTRY_GRID_PLANNED', signal_id=action.signal_id, step=leg.step,
              requested_points=points, effective_points=len(allocations), notional=str(float(notional)))
        for index, (price, share) in enumerate(allocations):
            quantity = notional * share / Fraction(price * spec.quanto_multiplier)
            size = quantity.numerator // quantity.denominator
            if size < min_units or Decimal(size) * price * spec.quanto_multiplier < spec.min_notional:
                raise ExecutionRejected('rounded entry quantity below contract minimum')
            if spec.max_size and size > spec.max_size:
                raise ExecutionRejected('entry order exceeds maximum contract size')
            result.append({'step': leg.step, 'grid_index': index,
                           'size': size if action.side is Side.LONG else -size,
                           'price': str(price),
                           'take_profit': str(action.take_profit) if action.take_profit else None,
                           'stop_loss': str(action.stop_loss) if action.stop_loss else None})
    return result
