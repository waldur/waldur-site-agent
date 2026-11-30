"""Store the passwords a backend created members' accounts with in Waldur.

A backend that creates a person's account with a password of its own (the LiteLLM
plugin's Open WebUI accounts under ``managed_password``) can hand that password to
Waldur, where only the person can reveal it, rather than the operator sending it.

Waldur says which offering users still have none (``has_initial_password``), read
once per pass, and the membership sync of each resource offers its members'
passwords until Waldur holds them: a push that failed, or one for an account
created before Waldur could take it, is made on a later pass. A Waldur that
predates initial passwords returns no such field, and nothing is sent.

The endpoints are called over plain HTTP until the generated client carries them.
"""

from __future__ import annotations

from collections.abc import Collection

import httpx
from waldur_api_client import AuthenticatedClient

from waldur_site_agent.backend import logger

OFFERING_USERS_PATH = "/api/marketplace-offering-users/"
FIELD = "has_initial_password"
_PAGE_SIZE = 200


def wants_initial_passwords(backend: object) -> bool:
    """Whether the backend creates accounts whose passwords Waldur should hold."""
    return bool(getattr(backend, "issues_initial_passwords", False))


def waiting_offering_users(
    waldur_rest_client: AuthenticatedClient, offering_uuid: str
) -> dict[str, str] | None:
    """``{username: offering user uuid}`` for OK offering users with no initial password.

    One listing per offering; the processor keeps it for the rest of its pass, so
    each resource's sync does not list the whole offering again. None when Waldur
    does not know initial passwords at all.
    """
    http = waldur_rest_client.get_httpx_client()
    waiting: dict[str, str] = {}
    url: str | None = OFFERING_USERS_PATH
    params: dict | None = {
        "offering_uuid": offering_uuid,
        "state": "OK",
        FIELD: "false",
        "field": ["uuid", "username", FIELD],
        "page_size": _PAGE_SIZE,
    }
    while url:
        response = http.get(url, params=params)
        response.raise_for_status()
        for row in response.json():
            if FIELD not in row:
                # This Waldur ignores the filter and the field: it has no place for
                # an initial password.
                return None
            if not row[FIELD] and row.get("username") and row.get("uuid"):
                waiting[str(row["username"])] = str(row["uuid"])
        url = _same_origin(http.base_url, response.links.get("next", {}).get("url"))
        params = None  # the next link carries them
    return waiting


def _same_origin(base_url: httpx.URL, link: str | None) -> str | None:
    """``link`` if it points back at Waldur; a next-page link elsewhere would get the token."""
    if not link:
        return None
    target = httpx.URL(link)
    if target.is_relative_url or (target.scheme, target.host, target.port) == (
        base_url.scheme,
        base_url.host,
        base_url.port,
    ):
        return link
    logger.warning(
        "Not following a next-page link to another server: %s", target.copy_with(query=None)
    )
    return None


def push_initial_passwords(
    waldur_rest_client: AuthenticatedClient,
    backend,  # noqa: ANN001
    waiting: dict[str, str],
    members: Collection[str],
) -> None:
    """Store the initial password of each of ``members`` Waldur does not hold yet.

    ``waiting`` is ``waiting_offering_users``; a member stored here is taken out of
    it, so a later resource of the same pass does not send them again. ``members``
    are the offering usernames the resource's sync left on the backend. A member the
    backend has no password for is skipped; one Waldur refuses is logged and retried
    on the next pass, including one renamed since ``waiting`` was listed (409), whose
    new account's password is then stored. The password itself is never logged.
    """
    http = waldur_rest_client.get_httpx_client()
    for username in sorted(set(members) & set(waiting)):
        password = backend.initial_password(username)
        if not password:
            continue
        offering_user_uuid = waiting[username]
        try:
            response = http.post(
                f"{OFFERING_USERS_PATH}{offering_user_uuid}/set_initial_password/",
                # The username the password was created for: Waldur refuses it
                # if the offering user has been renamed since it was listed.
                json={"password": password, "username": username},
            )
            response.raise_for_status()
        except httpx.HTTPError as exc:
            logger.warning(
                "Unable to store the initial password of %s (offering user %s) in "
                "Waldur, retrying on the next pass: %s",
                username,
                offering_user_uuid,
                _describe(exc),
            )
            continue
        del waiting[username]
        logger.info("Stored the initial password of %s in Waldur", username)


def _describe(exc: httpx.HTTPError) -> str:
    """The error without the request body, which carries the password."""
    if isinstance(exc, httpx.HTTPStatusError):
        return f"HTTP {exc.response.status_code}"
    return type(exc).__name__
