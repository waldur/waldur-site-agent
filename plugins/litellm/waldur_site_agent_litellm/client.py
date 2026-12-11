"""HTTP client for the LiteLLM proxy key-management API.

LiteLLM stores virtual keys sha256-hashed, so the plaintext ``sk-…`` is readable
exactly once, in the ``/key/generate`` response. Every later call therefore addresses
a key by its ``key_alias`` (which the agent chooses and which is stable) or by the
hash LiteLLM returns as ``token``. This client never caches plaintext.

It also manages LiteLLM *users*, which exist for a different reason than keys: see the
"users" section below.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Sequence
from typing import Any

import httpx

from waldur_site_agent.backend.exceptions import BackendError

logger = logging.getLogger(__name__)

DEFAULT_TIMEOUT = 30.0
# /key/list caps the page size; 100 keeps the number of round trips low without
# tripping it.
KEY_LIST_PAGE_SIZE = 100
# /user/list caps page_size at 100 server-side; asking for more is a 422.
USER_LIST_PAGE_SIZE = 100
# A defensive stop so a paging bug cannot spin forever against a live proxy.
MAX_PAGES = 1000
# Substrings LiteLLM uses when the entity asked about simply is not there. It answers
# 400 rather than 404 on some of these paths, so the status code alone cannot tell an
# absent user from a malformed request -- see ``_request``.
_MISSING_ENTITY_MARKERS = ("does not exist", "not found", "no user found")

# Path segments that name one object -- a key's hash, an Open WebUI user or group id --
# and are masked wherever a path goes into an error message. Those messages reach the
# key's ``error_message`` in Waldur, which the consumer reads, and a key hash there is
# what the proxy addresses the key by.
# ``/key/<hash>/regenerate`` is masked but ``/key/generate`` is not: a key's segment is
# one with more path after it.
_OBJECT_SEGMENT = re.compile(r"^(/key)/[^/]+(?=/)|^(/api/v1/users|/api/v1/groups/id)/[^/]+(?=/|$)")


def public_path(path: str) -> str:
    """``path`` with every object id masked, as it may appear in an error message."""
    return _OBJECT_SEGMENT.sub(lambda match: f"{match.group(1) or match.group(2)}/{{id}}", path)


def http_error(service: str, path: str, exc: httpx.HTTPError) -> str:
    """A fixed error message for a failed call, with what it answered logged instead.

    The body is not repeated in the message: it lands in the key's ``error_message``,
    which the consumer reads, and a LiteLLM error can echo part of the credential that
    was presented and its hash, internal paths, database errors, or another tenant's
    alias ("alias already exists"). The operator still has it, in the agent's log.
    """
    shown = public_path(path)
    if isinstance(exc, httpx.HTTPStatusError):
        status = exc.response.status_code
        logger.warning("%s %s answered %s: %s", service, shown, status, exc.response.text)
        return f"{service} {shown} failed with HTTP {status}"
    # httpx's text for a transport error can carry the request URL, hash and all.
    logger.warning("%s %s request error: %s", service, shown, exc)
    return f"{service} {shown} request error ({type(exc).__name__})"


# Keys the plugin writes into a LiteLLM user's ``metadata``. The proxy has no field of
# its own for "who does this belong to", and a user_id here is an email address, which
# says nothing about which resource is paying for it -- so ownership is recorded here.
# They live in the client rather than in either backend because both backends read
# them: the management one stamps them, the reporting one resolves usage through them.
META_RESOURCE = "waldur_resource"
META_USERNAME = "waldur_username"
# The dated history behind ``waldur_resource``: which resource owned the address on
# which days, so usage already recorded keeps billing where it was used after the
# address is released or moves. See ``ownership``.
META_OWNERSHIP = "waldur_ownership"
# On an offering whose keys are managed one by one, the person's chat follows their
# key: this holds the alias of the resource key assigned to them, or "" for none. Its
# presence is what says the person's chat follows a key at all; a user without it is
# on membership-based chat. The management backend stamps it, the reporting backend
# puts the person's chat usage on that key.
META_KEY = "waldur_api_key"
# Provenance. ``waldur_openwebui_id`` is the id of the Open WebUI account the plugin
# created or bound for this person: the only account it promotes, puts in model groups
# or deletes (see ``chat_accounts``). ``waldur_created`` marks a user the plugin created
# rather than one it found on the proxy: only those are ever deleted by the prune.
META_CHAT_ACCOUNT = "waldur_openwebui_id"
META_CREATED = "waldur_created"
# The id of the Open WebUI account the plugin itself created for this person, with
# their derived password. Only while it is still ``waldur_openwebui_id`` does the
# plugin hand that password to Waldur: a bound account has a password the plugin
# never knew.
META_CHAT_CREATED = "waldur_openwebui_created"

# The LiteLLM role every member is created with. ``internal_user_viewer`` can sign in
# to the admin UI but cannot create, edit or delete keys there. ``internal_user`` --
# what members were created as before -- can mint keys of its own, with no budget and
# every model, which Waldur never sees and so can neither bill, pause, rotate nor
# revoke. That matters as soon as members can sign in, e.g. when the operator turns on
# UI SSO against the same identity provider. Chat attribution is unaffected: the
# forwarded-header mapping writes the address onto the request without reading the
# role (``add_internal_user_from_user_mapping``).
MEMBER_ROLE = "internal_user_viewer"
# Records created before the switch still carry this; the management backend demotes
# the ones it owns, and both backends list it so nothing it still bills goes missing.
LEGACY_MEMBER_ROLE = "internal_user"
# Legacy first: a record demoted while the walk runs then lists under both roles (and is
# kept once) rather than under neither, which would drop its chat usage from a report.
# That holds within a page; across the legacy role's pages a demotion shifts later
# records up, so one can be skipped for that pass and is picked up on the next.
MEMBER_ROLES = (LEGACY_MEMBER_ROLE, MEMBER_ROLE)
# Restricts a minted key to the LLM API routes (chat, embeddings, models, ...). Keys the
# plugin mints carry no ``user_id``, which already keeps them off the management routes;
# this makes that the key's own policy rather than a side effect of LiteLLM's defaults.
KEY_TYPE_LLM_API = "llm_api"


def verify_ssl_setting(backend_settings: dict) -> bool:
    """Read ``verify_ssl``, defaulting to on.

    ``.get("verify_ssl", True)`` only covers an absent key: a bare ``verify_ssl:`` in
    the YAML is *present* and ``None``, which ``bool()`` reads as False and silently
    turns certificate verification off. Verification is not something to lose to a
    stray colon, so only an explicit false value disables it.
    """
    verify = backend_settings.get("verify_ssl")
    return True if verify is None else bool(verify)


def timeout_setting(backend_settings: dict) -> float:
    """Read ``timeout``, defaulting when it is absent or explicitly null.

    Same trap as ``verify_ssl``: a present-but-null value reaches ``float(None)`` and
    raises, taking the backend down at construction over an empty config line.
    """
    timeout = backend_settings.get("timeout")
    return DEFAULT_TIMEOUT if timeout is None else float(timeout)


class LiteLLMBackendError(BackendError):
    """Error raised for LiteLLM management API failures."""


class LiteLLMEnterpriseFeatureError(LiteLLMBackendError):
    """Raised when the proxy gates the requested endpoint behind a licence.

    Separate from the generic error so a caller can fall back to an
    OSS-available path instead of failing the operation. ``/key/{key}/regenerate``
    is the one this plugin actually hits.
    """


class LiteLLMClient:
    """Manages virtual keys on a LiteLLM proxy."""

    def __init__(self, backend_settings: dict) -> None:
        """Initialize the client from the offering's ``backend_settings``."""
        api_url = backend_settings.get("api_url")
        if not api_url:
            msg = "LiteLLM backend requires 'api_url' in backend_settings"
            raise LiteLLMBackendError(msg)
        api_token = backend_settings.get("api_token")
        if not api_token:
            msg = "LiteLLM backend requires 'api_token' (master or admin key) in backend_settings"
            raise LiteLLMBackendError(msg)

        self.api_url = str(api_url).rstrip("/")
        self.api_token = str(api_token)
        self.verify_ssl = verify_ssl_setting(backend_settings)
        self.timeout = timeout_setting(backend_settings)
        # One pooled client for the instance rather than one per call: a single
        # membership-sync pass makes a /key/list request per page and a /key/update,
        # /key/block or /key/delete per key, and a fresh client would pay a TCP and
        # TLS handshake for each of them. Same shape as the nextcloud and mup clients.
        self.session = httpx.Client(
            timeout=self.timeout,
            verify=self.verify_ssl,
            headers=self._headers(),
        )

    # --- transport --------------------------------------------------------------

    def _headers(self) -> dict:
        return {
            "Authorization": f"Bearer {self.api_token}",
            "Content-Type": "application/json",
        }

    def close(self) -> None:
        """Release the pooled connections."""
        self.session.close()

    def _request(
        self,
        method: str,
        path: str,
        *,
        params: dict | None = None,
        json_body: dict | None = None,
        none_on_404: bool = False,
        none_on_missing_entity: bool = False,
    ) -> Any:  # noqa: ANN401 - the proxy returns both dicts and lists
        """Perform one request, translating every failure into a backend error.

        ``none_on_404`` maps LiteLLM's "Key not found." onto ``None`` so callers can
        treat an absent key as a state rather than a failure — the block/unblock/info
        paths all run against a key that may legitimately have been removed at the
        proxy.

        ``none_on_missing_entity`` extends that to the paths where the proxy reports an
        absent object with a 400 instead: ``/user/info`` is the one this plugin hits.
        Without it, provisioning a user for the first time — the case where the lookup
        is *expected* to find nothing — would raise instead of falling through to the
        create. It is opt-in per call rather than global because on a write path the
        same prose means the operation failed, and swallowing that would report a
        create or a delete that never happened.
        """
        url = f"{self.api_url}{path}"
        try:
            response = self.session.request(method, url, params=params, json=json_body)
            if none_on_404 and response.status_code == httpx.codes.NOT_FOUND:
                return None
            if none_on_missing_entity and self._is_missing_entity(response):
                return None
            self._raise_for_enterprise(response, path)
            response.raise_for_status()
            return response.json()
        except LiteLLMBackendError:
            raise
        except httpx.HTTPError as exc:
            raise LiteLLMBackendError(http_error("LiteLLM", path, exc)) from exc
        except ValueError as exc:
            # response.json() raises ValueError on a non-JSON body behind a 2xx.
            msg = f"LiteLLM {public_path(path)} returned invalid JSON: {exc}"
            raise LiteLLMBackendError(msg) from exc

    @staticmethod
    def _is_missing_entity(response: httpx.Response) -> bool:
        """True when the response says the object asked about does not exist."""
        if response.is_success:
            return False
        if response.status_code not in (httpx.codes.BAD_REQUEST, httpx.codes.NOT_FOUND):
            return False
        try:
            body = response.text.lower()
        except Exception:  # pragma: no cover - httpx keeps the body in memory
            return False
        return any(marker in body for marker in _MISSING_ENTITY_MARKERS)

    @staticmethod
    def _raise_for_enterprise(response: httpx.Response, path: str) -> None:
        """Turn a licence refusal into :class:`LiteLLMEnterpriseFeatureError`.

        The proxy does not use one status for this: ``/key/{key}/regenerate`` answers
        500, ``/global/spend/report`` 400 and ``/key/spend/report`` 403, all carrying
        the same "You must be a LiteLLM Enterprise user" prose. Matching on the text
        is therefore the only reliable discriminator, and it has to happen before
        ``raise_for_status`` so the caller sees the specific type.

        The word "enterprise" alone, not that plus "license". The two errors are
        asymmetric: read a licence refusal as a generic failure and rotation breaks
        outright on every open-source proxy, while reading some other failure as a
        licence refusal only sends rotation down the delete-and-mint path, which is
        what an OSS proxy uses anyway. So the loose match is the safe one, and it
        cannot fire on a success.
        """
        if response.is_success:
            return
        try:
            body = response.text
        except Exception:  # pragma: no cover - httpx keeps the body in memory
            return
        if "enterprise" in body.lower():
            msg = f"LiteLLM {public_path(path)} is gated behind an enterprise licence"
            raise LiteLLMEnterpriseFeatureError(msg)

    # --- health -----------------------------------------------------------------

    def ping(self) -> bool:
        """Return True when the proxy reports itself healthy with a live database.

        The key API is useless without the database — virtual keys live there — so a
        proxy answering ``db: "Not connected"`` is treated as down rather than up.

        Authenticated like every other call: ``/health/readiness`` is open on a stock
        proxy, but one configured to require a key answers 401, and an unauthenticated
        probe would report the backend permanently down.
        """
        try:
            response = self.session.get(f"{self.api_url}/health/readiness")
            if response.status_code != httpx.codes.OK:
                return False
            payload = response.json()
        except (httpx.HTTPError, ValueError):
            logger.exception("LiteLLM readiness check failed")
            return False
        if not isinstance(payload, dict):
            return False
        return payload.get("db") == "connected"

    # --- keys -------------------------------------------------------------------

    def generate_key(
        self,
        key_alias: str,
        *,
        models: list | None = None,
        blocked: bool = False,
        max_budget: float | None = None,
        budget_duration: str | None = None,
        budget_limits: list | None = None,
        tpm_limit: int | None = None,
        rpm_limit: int | None = None,
        metadata: dict | None = None,
        spend: float | None = None,
    ) -> dict:
        """Mint a key and return the proxy's response.

        ``spend`` starts the key's spend above 0, counted against ``max_budget`` like
        its own: a delete-and-mint rotation carries the old key's month over with it.
        Sent only when positive. The proxy does not count it against ``budget_limits``.

        ``budget_limits`` are the key's budget windows, ``[{max_budget,
        budget_duration}]``; sent only when there are some, since a proxy that
        predates windows may refuse the field.

        No ``key`` is sent, so LiteLLM generates the material itself. That keeps the
        plugin working against a proxy with ``disable_custom_api_keys`` set, and
        avoids the agent inventing secrets for a system that only stores hashes.

        No ``duration`` is sent either: the keys do not expire, because Waldur owns
        the resource lifecycle and an expiry it does not know about would revoke
        access behind its back.

        ``key_type`` is always ``llm_api``, which LiteLLM turns into ``allowed_routes:
        ["llm_api_routes"]``: a key the plugin hands out can call models and nothing on
        the management API, whatever the proxy's defaults are.
        """
        body: dict = {"key_alias": key_alias, "key_type": KEY_TYPE_LLM_API}
        if models:
            body["models"] = list(models)
        if blocked:
            body["blocked"] = True
        if max_budget is not None:
            body["max_budget"] = max_budget
        if budget_duration is not None:
            body["budget_duration"] = budget_duration
        if budget_limits:
            body["budget_limits"] = [dict(window) for window in budget_limits]
        if tpm_limit is not None:
            body["tpm_limit"] = tpm_limit
        if rpm_limit is not None:
            body["rpm_limit"] = rpm_limit
        if metadata:
            body["metadata"] = dict(metadata)
        if spend:
            body["spend"] = spend

        payload = self._request("POST", "/key/generate", json_body=body)
        if not isinstance(payload, dict) or not payload.get("key"):
            msg = f"LiteLLM /key/generate returned no key for alias {key_alias}"
            raise LiteLLMBackendError(msg)
        return payload

    def list_keys(self, alias_prefix: str) -> list:
        """Return the full key records whose alias contains ``alias_prefix``.

        ``substring_matching`` narrows the query server-side, which keeps this from
        paging the proxy's whole key table. It is only a narrowing: the match is a
        substring, so ``res1-`` also returns ``res1-extra-1``. The caller applies the
        exact slot pattern — see
        :meth:`~waldur_site_agent_litellm.backend.LiteLLMBackend.list_resource_client_ids`.
        """
        return self._walk_keys({"key_alias": alias_prefix, "substring_matching": "true"})

    def list_user_keys(self, user_id: str) -> list:
        """Return the full key records owned by ``user_id``, matched exactly.

        The plugin mints its keys without a ``user_id``, so everything this returns was
        minted by someone else on the user's behalf -- typically the user themselves
        from the LiteLLM UI while they held a role that could.
        """
        return self._walk_keys({"user_id": user_id})

    def _walk_keys(self, filters: dict) -> list:
        keys: list = []
        page = 1
        while page <= MAX_PAGES:
            payload = self._request(
                "GET",
                "/key/list",
                params={
                    **filters,
                    "return_full_object": "true",
                    "page": page,
                    "size": KEY_LIST_PAGE_SIZE,
                },
            )
            if not isinstance(payload, dict):
                break
            batch = payload.get("keys") or []
            keys.extend(item for item in batch if isinstance(item, dict))
            # An empty page ends the walk whatever the metadata claims -- the same guard
            # the usage walk carries. ``total_pages`` counts the whole match, and a key
            # deleted between two requests leaves the proxy reporting a page that is no
            # longer there; trusting the count alone spends the rest of MAX_PAGES
            # fetching nothing. A page that carried nothing has nothing after it either.
            if not batch:
                break
            total_pages = payload.get("total_pages") or 0
            if page >= total_pages:
                break
            page += 1
        return keys

    def get_key(self, token: str) -> dict | None:
        """Return one key's record by hash, or None when the proxy has no such key."""
        payload = self._request(
            "GET", "/key/info", params={"key": token}, none_on_404=True
        )
        if not isinstance(payload, dict):
            return None
        info = payload.get("info")
        return info if isinstance(info, dict) else payload

    def update_key(self, token: str, fields: dict) -> None:
        """Apply ``fields`` to one key, addressed by hash."""
        body = dict(fields)
        body["key"] = token
        self._request("POST", "/key/update", json_body=body)

    def block(self, token: str) -> bool:
        """Block one key. Returns False when the proxy no longer holds it."""
        payload = self._request(
            "POST", "/key/block", json_body={"key": token}, none_on_404=True
        )
        return payload is not None

    def unblock(self, token: str) -> bool:
        """Unblock one key. Returns False when the proxy no longer holds it."""
        payload = self._request(
            "POST", "/key/unblock", json_body={"key": token}, none_on_404=True
        )
        return payload is not None

    def delete_keys(self, tokens: list) -> None:
        """Delete keys by hash. A no-op for an empty list."""
        if not tokens:
            return
        self._request("POST", "/key/delete", json_body={"keys": list(tokens)})

    def regenerate_key(self, token: str) -> str:
        """Rotate a key in place, keeping its alias, and return the new plaintext.

        Raises :class:`LiteLLMEnterpriseFeatureError` on a proxy without a licence —
        this endpoint is enterprise-only, so on the open-source build the caller has
        to fall back to delete-then-generate.
        """
        payload = self._request("POST", f"/key/{token}/regenerate", json_body={})
        if not isinstance(payload, dict) or not payload.get("key"):
            msg = "LiteLLM /key/regenerate returned no key"
            raise LiteLLMBackendError(msg)
        return str(payload["key"])

    # --- users ------------------------------------------------------------------
    #
    # A LiteLLM *user* is a different object from a virtual *key*. Keys carry the API
    # surface; users exist so chat traffic arriving on Open WebUI's single shared key
    # can be attributed to a person, because the proxy resolves the forwarded
    # ``X-OpenWebUI-User-Email`` header to ``user_id`` verbatim. That is why every user
    # here is created with ``user_id`` set to the person's email address rather than to
    # a UUID: Open WebUI mints its own opaque ids and offers no way to set one, and
    # LiteLLM declined to match on the ``user_email`` column (BerriAI/litellm#21927), so
    # the email is the only identifier the two systems can agree on.

    def create_user(
        self,
        user_id: str,
        *,
        user_email: str,
        user_alias: str | None = None,
        models: list | None = None,
        max_budget: float | None = None,
        budget_duration: str | None = None,
        tpm_limit: int | None = None,
        rpm_limit: int | None = None,
        max_parallel_requests: int | None = None,
        metadata: dict | None = None,
    ) -> dict:
        """Create one member with the :data:`MEMBER_ROLE` and return the proxy's response.

        The role is the viewer one so that a member who can sign in to the LiteLLM UI
        still cannot mint keys of their own there -- see :data:`MEMBER_ROLE`.

        ``auto_create_key`` is sent as false, against LiteLLM's own default of true. A
        key minted here would be a live credential that Waldur never sees: the agent
        does not keep key material, so it could not report it, and nothing in the
        portal could then rotate or revoke it. Every key this plugin is responsible for
        comes from ``generate_resource_keys`` and is reported to Waldur in the same
        breath — see the module docstring.
        """
        body: dict = {
            "user_id": user_id,
            "user_email": user_email,
            "user_role": MEMBER_ROLE,
            "auto_create_key": False,
        }
        if user_alias:
            body["user_alias"] = user_alias
        if models:
            body["models"] = list(models)
        if max_budget is not None:
            body["max_budget"] = max_budget
        if budget_duration is not None:
            body["budget_duration"] = budget_duration
        if tpm_limit is not None:
            body["tpm_limit"] = tpm_limit
        if rpm_limit is not None:
            body["rpm_limit"] = rpm_limit
        if max_parallel_requests is not None:
            body["max_parallel_requests"] = max_parallel_requests
        if metadata is not None:
            body["metadata"] = dict(metadata)

        payload = self._request("POST", "/user/new", json_body=body)
        if not isinstance(payload, dict):
            msg = f"LiteLLM /user/new returned no user record for {user_id}"
            raise LiteLLMBackendError(msg)
        return payload

    def get_user(self, user_id: str) -> dict | None:
        """Return one user's record, or None when the proxy has no such user.

        ``/user/info`` wraps the row in ``user_info`` on some versions and returns it
        flat on others; both shapes are unwrapped here so callers see one.

        A proxy that answers 400 rather than 404 for an unknown user is treated the
        same way. LiteLLM is not consistent about which it uses, and reading "no such
        user" as a transport failure would turn every first-time provision into an
        error instead of a create.
        """
        payload = self._request(
            "GET", "/user/info", params={"user_id": user_id}, none_on_404=True,
            none_on_missing_entity=True,
        )
        if not isinstance(payload, dict):
            return None
        info = payload.get("user_info")
        return info if isinstance(info, dict) else payload

    def update_user(self, user_id: str, fields: dict) -> None:
        """Apply ``fields`` to one user."""
        body = dict(fields)
        body["user_id"] = user_id
        self._request("POST", "/user/update", json_body=body)

    def delete_users(self, user_ids: list) -> None:
        """Delete users by id. A no-op for an empty list."""
        if not user_ids:
            return
        self._request("POST", "/user/delete", json_body={"user_ids": list(user_ids)})

    def list_users(self, roles: Sequence[str] = MEMBER_ROLES) -> list:
        """Return every user record holding one of ``roles``, each user once.

        Used to rebuild the email-to-resource map from the proxy itself, so the
        reporting backend -- which never sees Waldur's team lists -- can attribute chat
        usage without the management backend having to hand anything over.

        ``/user/list`` filters on a single role (a comma-separated list matches
        nothing), so each role is walked on its own. Both member roles are the default:
        records created before members became viewers still bill until they are
        demoted. The legacy role is walked first, so a user demoted between the two
        walks is seen twice -- and kept once, as first seen -- rather than missed. The
        walk pages by offset, so a demotion while the legacy role is still being paged
        can push a later record past the page being read; it is seen on the next pass.
        """
        if isinstance(roles, str):
            roles = (roles,)
        users: list = []
        seen: set = set()
        for role in roles:
            for record in self._list_users_with_role(role):
                user_id = record.get("user_id")
                if user_id:
                    if user_id in seen:
                        continue
                    seen.add(user_id)
                users.append(record)
        return users

    def _list_users_with_role(self, role: str) -> list:
        users: list = []
        page = 1
        while page <= MAX_PAGES:
            payload = self._request(
                "GET",
                "/user/list",
                params={"role": role, "page": page, "page_size": USER_LIST_PAGE_SIZE},
            )
            if not isinstance(payload, dict):
                break
            batch = payload.get("users") or []
            users.extend(item for item in batch if isinstance(item, dict))
            # Same guard as the key walk: an empty page ends it whatever the metadata
            # says, so a proxy that never clears ``total_pages`` cannot spin MAX_PAGES
            # requests inside one pass.
            if not batch:
                break
            total_pages = payload.get("total_pages") or 0
            if page >= total_pages:
                break
            page += 1
        return users
