"""Fit a limit to the precision a backend can hold.

Waldur can hand the agent a fractional limit (an offering component with
``limit_decimal_places``), but what a backend can *hold* is a property of the
deployment, not of the offering: SLURM wants whole TRES-minutes, a Kubernetes
quantity takes decimals. Each component therefore declares its precision as
``decimal_places`` in ``backend_components`` (per target under
``target_components`` when a ``ComponentMapper`` is in use), defaulting to 0.

A value with more decimals than that is floored: the backend never grants more
than was ordered. The floor is logged at warning with the requested and applied
values, because a limit that bills at 2.75 and enforces at 2 must not happen
silently.
"""

from __future__ import annotations

import logging
import math
from collections.abc import Mapping
from typing import Literal, overload

logger = logging.getLogger(__name__)

#: Decimals kept before flooring, to drop binary float noise: ``0.29 * 100`` is
#: ``28.999999999999996``, and a plain floor would turn the 29 asked for into 28.
_NOISE_DECIMALS = 9


@overload
def fit_limit(component: str, value: float, decimal_places: Literal[0] = 0) -> int: ...


@overload
def fit_limit(component: str, value: float, decimal_places: int) -> int | float: ...


def fit_limit(component: str, value: float, decimal_places: int = 0) -> int | float:
    """Floor ``value`` to ``decimal_places``, warning when that loses part of it.

    Args:
        component: Component name, for the warning.
        value: The limit in backend units (after any ``unit_factor`` or mapping factor).
        decimal_places: How many decimals the backend can hold; 0 means integers.

    Returns:
        An ``int`` when ``decimal_places`` is 0, otherwise a ``float``.
    """
    places = max(int(decimal_places or 0), 0)
    requested = round(value, _NOISE_DECIMALS)
    scale = 10**places
    applied: int | float
    if places == 0:
        applied = math.floor(requested)
    else:
        applied = math.floor(round(requested * scale, _NOISE_DECIMALS)) / scale
    if applied != requested:
        logger.warning(
            "Limit for component %s cannot be held at %d decimal place(s): "
            "requested %s, applied %s",
            component,
            places,
            requested,
            applied,
        )
    return applied


def fit_limits(
    limits: Mapping[str, float], precisions: Mapping[str, int]
) -> dict[str, int | float]:
    """Apply :func:`fit_limit` to every component, with its precision from ``precisions``."""
    return {key: fit_limit(key, value, precisions.get(key, 0)) for key, value in limits.items()}


def held_in_waldur_units(held: float, unit_factor: float) -> int | float:
    """Express a value the backend holds in Waldur units: ``held / unit_factor``.

    What a backend writes back to Waldur after fitting a limit, so the resource is
    billed for what is enforced. Float noise is dropped, and a whole result is an
    ``int`` so an integer limit reaches Waldur as it did before.
    """
    value = round(held / unit_factor, _NOISE_DECIMALS) if unit_factor else held
    return int(value) if float(value).is_integer() else value
