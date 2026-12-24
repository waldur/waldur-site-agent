"""Reading fields of the generated Waldur API client's models."""

from __future__ import annotations

from typing import TypeVar

from waldur_api_client.types import Unset

from waldur_site_agent.backend.exceptions import MissingApiFieldError

T = TypeVar("T")


def present(value: T | Unset | None, name: str) -> T:
    """The value of a field the agent cannot work without.

    The generated client types every response field as possibly missing, since a
    request may ask for some fields only. Use this where the field was asked for
    and going on without it would send a wrong request or name a backend account
    after a placeholder. Where a missing field has a meaning, check for it instead.

    Args:
        value: The field as read from the model.
        name: How to call the field in the error, for example ``order.uuid``.

    Raises:
        MissingApiFieldError: If Waldur left the field out or sent null.
    """
    if value is None or isinstance(value, Unset):
        raise MissingApiFieldError(name)
    return value
