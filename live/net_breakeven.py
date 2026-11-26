"""Net exit prices for linear contracts, in settlement currency."""

from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR


def net_exit_price(position, spec, fee: Decimal, *, include_realized: bool) -> Decimal:
    size = Decimal(str(position['size']))
    entry = Decimal(str(position['entry_price']))
    realized = Decimal(str(position['realised_pnl']))
    step, multiplier = spec.price_step, spec.quanto_multiplier
    if not all(n.is_finite() for n in (size, entry, realized, fee, step, multiplier)):
        raise ValueError('non-finite exit pricing input')
    if not size or entry <= 0 or step <= 0 or multiplier <= 0 or not 0 <= fee < 1:
        raise ValueError('invalid exit pricing input')
    # A partial exit must clear its price loss and close fee even if earlier
    # realized gains could cover it. Charge accrued losses conservatively.
    credit = realized if include_realized else min(realized, Decimal(0))
    quantity = abs(size) * multiplier
    if size > 0:
        price = (entry - credit / quantity) / (1 - fee)
        rounding = ROUND_CEILING
    else:
        price = (entry + credit / quantity) / (1 + fee)
        rounding = ROUND_FLOOR
    return (price / step).to_integral_value(rounding=rounding) * step
