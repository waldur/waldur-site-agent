"""How a usage figure is rounded to the two decimals Waldur stores.

``nearest`` is what the agent has always done. ``up`` bills any usage at all: a
resource that held 50 MB for a month, billed in TiB-days, accrues 0.0014 and is
reported as 0.01 instead of 0.00.

Rounding up only ever applies to the figure sent. The exact figure stays where it
is kept -- the accrual checkpoint, a backend's own counters -- so the excess never
exceeds one step per resource and period, however many passes report it.
"""

from __future__ import annotations

from decimal import ROUND_CEILING, Decimal, InvalidOperation
from typing import Literal

NEAREST = "nearest"
UP = "up"
UsageRounding = Literal["nearest", "up"]

# What Waldur keeps of a usage figure.
STEP = Decimal("0.01")

# Rounding up first drops float noise at the precision the accrual checkpoint
# records, so 0.030000000000000002 -- what 0.03 can come back as from float
# arithmetic -- is sent as 0.03, not 0.04, and the figure sent is always the
# checkpoint's own total rounded up.
_NOISE = Decimal("0.000001")


def round_usage(amount: float | Decimal, rounding: str = NEAREST) -> float:
    """``amount`` at two decimals, rounded the way the component asks."""
    if rounding != UP:
        return round(float(amount), 2)
    try:
        exact = Decimal(str(amount)).quantize(_NOISE)
    except InvalidOperation:
        # Not a finite number: left to the callers' own guards, as round() leaves it.
        return float(amount)
    return float(exact.quantize(STEP, rounding=ROUND_CEILING))


def component_rounding(backend_components: dict, component: str) -> str:
    """The ``usage_rounding`` a component's configuration sets, ``nearest`` by default."""
    config = backend_components.get(component) or {}
    return UP if config.get("usage_rounding") == UP else NEAREST


def stored_matches(exact: Decimal, stored: Decimal, rounding: str = NEAREST) -> bool:
    """Whether ``stored`` is what the agent would have written for ``exact``.

    Rounded to nearest, it lies within half a step of the exact figure; rounded up,
    up to a whole step above it -- and the checkpoint's last digit, which the float
    the figure was rounded from can differ in. A figure outside that was changed by
    someone else.
    """
    above = STEP + _NOISE if rounding == UP else STEP / 2
    return -STEP / 2 <= stored - exact <= above
