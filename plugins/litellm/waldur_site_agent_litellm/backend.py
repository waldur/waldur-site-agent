"""LiteLLM backend: manages virtual keys on a LiteLLM proxy.

This is the management (order-processing) backend. Token usage is reported by the
separate ``litellm-usage`` reporting backend, so ``_get_usage_report`` here returns
nothing.

The proxy stores keys sha256-hashed and hands out the plaintext exactly once, in the
``/key/generate`` response. The agent therefore never holds a key after provisioning
(Waldur does, encrypted) and addresses every later operation by the key's alias — the
slot name ``<resource_backend_id>-<n>`` this module assigns — resolving it to the hash
the proxy needs through ``/key/list``.
"""

from __future__ import annotations

import datetime
import logging
import math
import re
import threading
import time
import uuid
from collections.abc import Iterator

from waldur_api_client.api.marketplace_resource_api_keys import (
    marketplace_resource_api_keys_list,
)
from waldur_api_client.client import AuthenticatedClient
from waldur_api_client.models.resource import Resource as WaldurResource
from waldur_api_client.models.resource_api_key_state import ResourceApiKeyState

from waldur_site_agent.backend import ALL_MODELS, DEFAULT_RESOURCE_KEY_COUNT, backends
from waldur_site_agent.backend.exceptions import BackendError
from waldur_site_agent.backend.structures import BackendResourceInfo
from waldur_site_agent.common import WALDUR_SITE_AGENT_MEMBERSHIP_SYNC_PERIOD_MINUTES
from waldur_site_agent.common.spending_limits import resource_spending_limits

from . import chat_accounts, ownership
from .client import (
    LEGACY_MEMBER_ROLE,
    MEMBER_ROLE,
    META_CHAT_ACCOUNT,
    META_CHAT_CREATED,
    META_CREATED,
    META_KEY,
    META_OWNERSHIP,
    META_RESOURCE,
    META_USERNAME,
    LiteLLMBackendError,
    LiteLLMClient,
    LiteLLMEnterpriseFeatureError,
)
from .openwebui import ROLE_ACTIVE, ROLE_DISABLED, OpenWebUIClient, OpenWebUIError
from .reporting import chat_spend_by_user, shared_keys_setting, warn_unset_shared_keys
from .usage_client import LiteLLMUsageClient

logger = logging.getLogger(__name__)

# Inference resources get two keys so one can be rotated with no downtime. Taken from
# the core, because common.utils reconciles the count against what Waldur already
# holds and so has to agree with this module on the target.
_DEFAULT_KEY_COUNT = DEFAULT_RESOURCE_KEY_COUNT

# Waldur limit names this backend mirrors onto the key as a metering backstop, and the
# LiteLLM field each maps to. Waldur remains the enforcement authority (report -> pause
# -> block); these only stop a burst between two reporting cycles from outrunning it.
_LIMIT_FIELDS = {
    "token_cost": "max_budget",
    "tpm": "tpm_limit",
    "rpm": "rpm_limit",
}

# The reset period written next to every ``max_budget``. Waldur counts limits per UTC
# calendar month, and ``1mo`` resets the key's spend at 00:00 on the 1st, in the proxy's
# timezone. Any other window disagrees with Waldur's month: a person Waldur resumes on
# the 1st would stay refused by the proxy until its own reset, with nothing in Waldur
# saying why. So the offering's ``budget_duration`` setting is not consulted.
BUDGET_DURATION = "1mo"

# The proxy windows a key's spend is capped in beside ``max_budget``, one per Waldur
# spending-limit period: ``budget_limits`` on the key, each ``{max_budget,
# budget_duration}``. ``1d`` resets at 00:00 UTC and ``7d`` on Monday at 00:00 UTC,
# with Waldur's day and week (checked on LiteLLM 1.98 and 1.106). The month stays on
# ``max_budget`` with BUDGET_DURATION. A quarter or a year has no duration that resets
# with Waldur's -- ``3mo`` is refused, ``90d`` runs from the day it was written, ``1y``
# silently resets daily -- so those limits are Waldur's pause alone. So is ``total``,
# which never resets. ``budget_limits`` takes no window without a duration (LiteLLM
# 1.106 refuses a missing or null one and never enforces ``""``). The key's one
# ``max_budget`` and ``spend`` already carry the month with BUDGET_DURATION, and that
# ``spend`` returns to 0 on the 1st. And ``spend`` is per key: delete-and-mint rotation
# starts it at 0 (an enterprise regenerate keeps it), while Waldur's total is per
# resource, or per key across rotations.
BUDGET_WINDOWS = {"day": "1d", "week": "7d"}

# What a spending limit on the proxy's spend is mapped to, by period, beside the
# ``_LIMIT_FIELDS`` names: the month joins ``token_cost``'s ``max_budget``, a day or a
# week becomes a window. Kept apart from ``token_cost`` because a limit-based
# ``token_cost`` arrives with an order and a spending limit without one, so each can
# be replaced while the other is kept.
_SPEND_LIMITS = {"month": "spend/month", "day": "spend/day", "week": "spend/week"}
_BUDGET_NAMES = (*_LIMIT_FIELDS, *_SPEND_LIMITS.values())

# What the plugin records in a key's ``metadata``. The proxy has a ``blocked`` flag but
# no reason for it, and one set of limit fields that has to hold the tighter of two
# limits, so the inputs behind both are kept on the key they describe.
#
# ``waldur_key_paused``: the key was paused on its own (a per-key pause), not because
# its resource is paused. A resource restore must leave such a key blocked.
# ``waldur_resource_paused``: the key's ``blocked`` was last written for its resource --
# True when the agent blocked it because the resource is paused, False when it wrote it
# serving. A resource restore unblocks only a key stamped True, so a key an operator
# blocked on the proxy by hand (a leaked one, say) stays blocked. A key written before
# the stamp existed carries neither value; see ``_blocked_for_resource``.
# ``waldur_key_limits``: the key's own limits, by Waldur component name.
# ``waldur_resource_limits``: the resource's limits as last reconciled. A key added
# between two reconciliations starts from them: the per-key command carries only the
# key's own limits, not its resource's.
# ``waldur_key_models``: the key's model list as Waldur sent it (``["*"]``, names, or
# ``[]``). The key's ``models`` is that list resolved against the offering's ``models``
# setting at the time, and Waldur sends nothing when the setting changes -- the key's
# list in Waldur is still the same -- so the membership sync resolves it again from this.
# ``waldur_holder_chat_spend``: the holder's chat this month, taken off the key's
# ``max_budget`` when it was last written. A pass that cannot read chat spend keeps it
# rather than dropping it, so a failed read never loosens the cap.
# ``waldur_holder_chat_spend_windows``: the same for the day and week windows,
# ``{period: spend}``.
# ``waldur_carried_spend_windows``: the slot's spend in its day and week windows when a
# delete-and-mint rotation minted this key, ``{period: {"since": YYYY-MM-DD, "spend":
# x}}``. The proxy counts a window per key hash, so the new key's windows start at 0;
# every budget written while the window is still the one ``since`` names is net of this.
META_KEY_PAUSED = "waldur_key_paused"
META_RESOURCE_PAUSED = "waldur_resource_paused"
META_KEY_LIMITS = "waldur_key_limits"
META_RESOURCE_LIMITS = "waldur_resource_limits"
META_KEY_MODELS = "waldur_key_models"
META_HOLDER_CHAT = "waldur_holder_chat_spend"
META_HOLDER_CHAT_WINDOWS = "waldur_holder_chat_spend_windows"
META_CARRIED_WINDOWS = "waldur_carried_spend_windows"

# ``waldur_resource_uuid``: the Waldur resource the key was minted for. An alias only
# says which slot pattern a key falls in, and under ``slug`` that pattern is chosen by
# whoever orders the resource -- it can match a key an operator made by hand, or the
# keys of another resource that got the same backend id. A key is the resource's only
# when it carries this stamp, and carries its UUID wherever the call knows it.
META_KEY_RESOURCE = "waldur_resource_uuid"
# Keys minted before the stamp existed carry the limit stamps instead, which only this
# plugin writes. They stay the resource's; a key with none of these is not the plugin's.
_LEGACY_KEY_MARKERS = (META_RESOURCE_LIMITS, META_KEY_LIMITS, META_KEY_PAUSED)

# Held across each read-modify-write of a key's metadata. ``/key/update`` replaces
# ``metadata`` whole, and in event mode the hourly status pass rewrites budgets on the
# main thread while STOMP handlers pause and update keys on theirs: a pause landing
# between another writer's read and write would be dropped, and the next restore would
# unblock the key. Separate agent processes are not covered.
_KEY_METADATA_LOCK = threading.RLock()

# The proxy reads an empty ``models`` on a key as every model, so a key Waldur allows
# no model gets this name, the proxy's reserved one, as its only model. No deployment
# carries it: a call to a real model answers 403 and the key's ``/v1/models`` is empty.
NO_MODELS = "no-default-models"

# Open WebUI groups this plugin owns: one per model of the offering, named after it.
# A person is in the group of every model their key allows, and of no other, so the
# prefix is also what keeps the plugin away from groups an operator made by hand.
CHAT_MODEL_GROUP_PREFIX = "waldur-model-"

# How long the proxy's internal-user listing stays reusable, in seconds. ``/user/list``
# cannot be filtered by metadata, so establishing which users belong to one resource
# means walking every internal user on the proxy -- and the membership processor pulls
# one resource at a time, which without this would repeat that walk per resource per
# pass. Half the membership-sync period for the same reason the usage cache uses half
# the report period: it covers the whole of one pass and expires before the next.
_USER_CACHE_TTL = WALDUR_SITE_AGENT_MEMBERSHIP_SYNC_PERIOD_MINUTES * 60 * 0.5

# Account provisioning modes for the chat surface.
#
# ``sso``: Open WebUI is fronted by an identity provider (the same one as Waldur), so
# an account materializes on first login with the address the IdP asserts. The agent
# creates nothing -- there is no password to mint, transport or store -- and only ever
# revokes. This is the target state and the default. Any ``user``/``pending`` account
# under the member's address is taken to be theirs and recorded as such: accounts from
# LDAP or trusted-header sign-in carry no mark of their origin, so there is nothing
# finer to go on. Requires ``ENABLE_SIGNUP=False``, so that only the IdP makes accounts.
#
# ``managed_password``: the agent creates the account itself, mirroring what an admin
# does by hand today. It exists because that is where most deployments start, not
# because it is good: Waldur has no channel to hand a password to an end user. So the
# operator sets a ``password_secret`` and each account gets a password derived from it
# and the address (``chat_accounts.derived_password``), which the operator hands out.
# The old shared ``initial_password`` is not used: every member was told it, so a
# password derived from it would be one any member could compute. Requires
# ``ENABLE_SIGNUP=False``: the agent never adopts a self-registered account, but with
# signup on, one can take the address first.
PROVISIONING_SSO = "sso"
PROVISIONING_MANAGED_PASSWORD = "managed_password"  # noqa: S105 - a mode name, not a secret

# What a new resource's backend id -- and so every key alias beneath it -- is derived from.
#
# ``uuid`` (default): the resource UUID hex. Nothing but the agent writes aliases of that
# shape, so a hand-made key can never fall inside a resource's slot pattern.
#
# ``slug``: whatever the order processor passes in, i.e. ``allocation_prefix`` plus the
# resource slug. The slug comes from a name the ordering user picks, and key aliases
# share the proxy's one global namespace with every hand-made key, so a resource can be
# named after an existing key's stem. The ownership stamp below is what keeps such a key
# out of the resource, and a create over one is refused.
BACKEND_ID_SOURCE_SLUG = "slug"
BACKEND_ID_SOURCE_UUID = "uuid"
_BACKEND_ID_SOURCES = (BACKEND_ID_SOURCE_SLUG, BACKEND_ID_SOURCE_UUID)


# What ``_ensure_litellm_user`` did with the address's record, when it did not refuse it.
CLAIM_CREATED = "created"  # made the record
CLAIM_OPENED = "opened"  # opened this resource's period on a record that existed
CLAIM_HELD = "held"  # the resource already held it open


def _finite_limit(name: str, value: object) -> float | None:
    """A limit value as a finite number, or None when it is none or cannot be one.

    Waldur sends numbers, or decimals as strings; a stamp read back off a key is JSON.
    A number is kept as it is (an ``int`` stays one, for ``tpm_limit``), a numeric
    string is read as a float. A value that is not a finite number limits nothing and
    is dropped with a warning, rather than failing the pass over every key for one bad
    value.
    """
    if value is None:
        return None
    number: float | None = None
    if isinstance(value, int | float) and not isinstance(value, bool):
        number = value
    elif isinstance(value, str):
        try:
            number = float(value)
        except ValueError:
            number = None
        else:
            # "100" stays an int for ``tpm_limit``; "9.5" is a float.
            if number.is_integer() and value.strip().lstrip("+-").isdigit():
                number = int(number)
    if number is None or not math.isfinite(number):
        logger.warning("Ignoring limit %s=%r: it is not a finite number", name, value)
        return None
    return number


class LiteLLMBackend(backends.BaseBackend):
    """Provisions LiteLLM virtual keys from Waldur orders."""

    # LiteLLM mints each key and returns the plaintext once; the agent applies it and
    # only then reports it to Waldur (encrypted) via the provider endpoints. A resource
    # owns many keys, each a "<backend_id>-<n>" alias.
    supports_resource_api_keys = True
    # Each key is its own record on the proxy, so it can be minted, paused, resumed,
    # reconfigured and deleted alone. Its model list is enforced by the proxy; of its
    # limits, those with a proxy field (``_LIMIT_FIELDS``) become a backstop on it.
    supports_resource_api_key_lifecycle = True
    # A key's per-period limits reach the proxy as budget windows (BUDGET_WINDOWS).
    supports_spending_limit_periods = True
    # On an offering with both a chat surface and per-key management, a person's chat
    # follows the key assigned to them: open while it serves, limited to its models.
    # The plugin learns who holds which key from the core -- set per instance below,
    # since an API-only offering has no use for it and each ask costs a Waldur listing.
    requires_resource_key_assignees = False

    # ``mint_resource_key`` takes the resource's UUID, which it stamps on the key as
    # its owner (``META_KEY_RESOURCE``); pause, downscale, restore and
    # ``set_resource_limits`` take it to act on that resource's keys only.
    takes_resource_uuid = True

    # The order processor's Waldur client, so a pull and a terminate can ask which
    # unstamped keys Waldur holds for the resource (``_claim_waldur_keys``).
    wants_waldur_client = True

    def __init__(
        self, backend_settings: dict, backend_components: dict[str, dict]
    ) -> None:
        """Initialize the backend from offering settings and components."""
        super().__init__(backend_settings, backend_components)
        self.backend_type = "litellm"

        api_url = backend_settings.get("api_url")
        if not api_url:
            msg = "LiteLLM backend requires 'api_url' in backend_settings"
            raise BackendError(msg)
        self.api_url = str(api_url).rstrip("/")

        # Optional per-offering allowlist pushed onto every key the offering mints.
        # An empty list means "every model the proxy serves"; LiteLLM treats an absent
        # `models` that way, so it is only sent when non-empty.
        models = backend_settings.get("models") or []
        self.models = [str(model) for model in models]
        configured_duration = backend_settings.get("budget_duration")
        if configured_duration not in (None, BUDGET_DURATION):
            logger.warning(
                "Ignoring budget_duration=%r: the max_budget backstop always resets on "
                "the 1st of the month (%r), the month Waldur counts limits in",
                configured_duration,
                BUDGET_DURATION,
            )
        self.budget_duration = BUDGET_DURATION
        # The components metered by the proxy's own spend, whose spending limits the
        # key's budgets mirror: ``token_cost``, and any component ``component_metrics``
        # feeds from it (``inference_cost: token_cost``). A spending limit on another
        # component has no proxy field and is Waldur's to enforce.
        self.spend_components = {"token_cost"} | {
            str(name)
            for name, metric in dict(backend_settings.get("component_metrics") or {}).items()
            if metric == "token_cost"
        }
        self.default_tpm_limit = backend_settings.get("tpm_limit")
        self.default_rpm_limit = backend_settings.get("rpm_limit")

        self.backend_id_source = str(
            backend_settings.get("resource_backend_id_source") or BACKEND_ID_SOURCE_UUID
        )
        if self.backend_id_source not in _BACKEND_ID_SOURCES:
            msg = (
                f"Unknown resource_backend_id_source {self.backend_id_source!r}; "
                f"expected one of {', '.join(_BACKEND_ID_SOURCES)}"
            )
            raise BackendError(msg)
        # Under ``slug`` two resources can derive the same backend id (``project_slug``
        # naming), and they would then share every key-pattern call that carries only
        # the backend id: pause, unblock, limits. The create refusal catches that only
        # when the first resource already has keys, so Waldur's backend-id history is
        # checked as well, whatever ``check_backend_id_uniqueness`` says.
        self.requires_unique_backend_id = self.backend_id_source == BACKEND_ID_SOURCE_SLUG

        # The limits of the resource currently being provisioned, as
        # ``(backend_id, limits)``. The core mints the keys in a separate call
        # (``generate_resource_keys``) that carries only the backend id, so the limits
        # read in ``_provision`` are parked here for it. Same process, same order, a
        # few calls apart; anything that misses this window is repaired by
        # ``sync_resource_limits`` on the next cycle.
        self._pending_limits: tuple[str, dict] | None = None
        # ``(backend_id, resource UUID)`` of the resource being provisioned, for the same
        # reason: the prune and the mint that follow ``_provision`` carry only the
        # backend id, and the keys they touch are told apart by the UUID. Not consumed,
        # since both calls read it; a stale value is harmless because it is only read
        # back for the backend id it was parked under.
        self._provisioning: tuple[str, str] | None = None
        # Bound by the order processor (``wants_waldur_client``); None when the backend
        # is driven without one, and unstamped keys then stay unclaimed.
        self.waldur_rest_client: AuthenticatedClient | None = None
        # ``(backend_id, resource UUID)`` of the pull in progress, so the existence
        # check under it counts only that resource's keys. Keyed by backend id like
        # ``_provisioning``: a pull of another resource reads None and falls back to
        # any stamp.
        self._pulling: tuple[str, str] | None = None

        # Resources this instance last paused or downscaled, until it restores them.
        # The proxy has no object for a resource, so a resource with no keys has
        # nowhere on it to record a pause. Waldur holds the authoritative flag, and the
        # core re-applies it on this same instance right before every per-key mint
        # (``_apply_resource_pause``), so a key added to a keyless paused resource
        # still lands blocked.
        self._paused_resources: set = set()

        self.litellm_client = LiteLLMClient(backend_settings)

        # Optional chat surface. Absent settings mean "API only": the offering sells
        # keys and nothing here touches Open WebUI, which is why this is a nested block
        # rather than a set of top-level settings -- an offering that does not sell chat
        # should not have to name empty values for it.
        openwebui_settings = backend_settings.get("openwebui") or {}
        self.openwebui_settings = dict(openwebui_settings)
        self.openwebui_client = (
            OpenWebUIClient(self.openwebui_settings) if self.openwebui_settings else None
        )
        self.openwebui_url = str(self.openwebui_settings.get("url") or "").rstrip("/")
        self.requires_resource_key_assignees = self.openwebui_client is not None
        self.account_provisioning = str(
            self.openwebui_settings.get("account_provisioning") or PROVISIONING_SSO
        )
        self.password_secret = self.openwebui_settings.get("password_secret")
        if (
            self.openwebui_client
            and self.account_provisioning == PROVISIONING_MANAGED_PASSWORD
            and not self.password_secret
        ):
            # ``initial_password`` is not accepted in its place, on purpose: it was the
            # password every member was told, and the derivation is public, so keying it
            # with that value would let any member compute everyone's password.
            msg = (
                "Open WebUI account_provisioning is 'managed_password' but no "
                "'password_secret' is set. Set it to a new random value that has never "
                "been shown to anyone -- not the old 'initial_password', which every "
                "member was told and which is no longer used"
            )
            raise BackendError(msg)
        # Accounts created before this cutoff are adopted as the plugin's own: those it
        # made before it recorded which ones it made. See ``chat_accounts``.
        try:
            self.bind_accounts_created_before = chat_accounts.parse_cutoff(
                self.openwebui_settings.get("bind_accounts_created_before")
            )
        except ValueError as exc:
            msg = f"Open WebUI bind_accounts_created_before is not an ISO date: {exc}"
            raise BackendError(msg) from exc
        # Whether losing access demotes the account or deletes it. Demotion is the
        # default: it ends access just as completely (Open WebUI refuses a 'pending'
        # account) while keeping the person's chat history, so re-adding them later
        # restores what they had instead of handing back an empty product.
        self.remove_chat_accounts = bool(self.openwebui_settings.get("delete_accounts_on_removal"))

        # How long a removed member's user record outlives their removal, in calendar
        # months counting the current one. The record is what bills the chat usage they
        # had before they left, so it has to cover every month the agent still reports;
        # the default covers the largest ``reporting_periods`` the agent accepts.
        retention = backend_settings.get("ownership_retention_months")
        self.ownership_retention_months = (
            ownership.DEFAULT_RETENTION_MONTHS if retention is None else int(retention)
        )
        if self.ownership_retention_months < 1:
            msg = "ownership_retention_months must be at least 1 (the current month)"
            raise BackendError(msg)

        # Where chat runs on Open WebUI's shared key, the proxy never counts it against a
        # person's own key, so the key's budget is written net of their chat: read from
        # the spend API, like the usage report. An API-only offering has no chat to read.
        # The chat is the calendar month's, the window the budget resets on.
        self.usage_client = (
            LiteLLMUsageClient(backend_settings) if self.openwebui_client is not None else None
        )
        # ``(fetched at, (start, end), {email: spend})``, cached like the user listing.
        self._chat_spend_cache: tuple[float, tuple, dict] | None = None
        # The keys whose per-person rows are chat (``reporting.shared_keys_setting``).
        self.shared_keys = shared_keys_setting(self.openwebui_settings)
        warn_unset_shared_keys(self.openwebui_settings)
        # Reads a slot's window spend for a delete-and-mint rotation; built on first use,
        # since an API-only offering has no ``usage_client``.
        self._window_usage_client: LiteLLMUsageClient | None = None

        # ``/user/list`` results, cached for part of a pass -- see _USER_CACHE_TTL.
        self._users_cache: tuple[float, dict] | None = None
        # ``{model: group id}`` of the chat model groups, and the ids of every group
        # under the plugin's prefix, retired models' included; cached like the users.
        self._model_groups_cache: tuple[float, dict, frozenset] | None = None

    # --- health / introspection -------------------------------------------------

    def ping(self, raise_exception: bool = False) -> bool:
        """Check the LiteLLM proxy is reachable and its key database is live."""
        if self.litellm_client.ping():
            return True
        if raise_exception:
            msg = "LiteLLM backend is not available"
            raise BackendError(msg)
        return False

    def diagnostics(self) -> bool:
        """Log backend configuration and report reachability."""
        logger.info("=== LiteLLM backend diagnostics ===")
        logger.info("Proxy URL: %s", self.api_url)
        logger.info("Model allowlist: %s", self.models or "<all models>")
        logger.info(
            "Key backstops: budget_duration=%s tpm=%s rpm=%s",
            self.budget_duration,
            self.default_tpm_limit,
            self.default_rpm_limit,
        )
        logger.info("Components: %s", list(self.backend_components.keys()))
        if self.openwebui_client is None:
            logger.info("Chat surface: not configured (API-only offering)")
        else:
            logger.info(
                "Chat surface: %s (provisioning=%s, removal=%s, reachable=%s)",
                self.openwebui_client.api_url,
                self.account_provisioning,
                "delete" if self.remove_chat_accounts else "disable",
                self.openwebui_client.ping(),
            )
            if self.account_provisioning != PROVISIONING_MANAGED_PASSWORD:
                adopted = "any account under a member's address (sso)"
            elif self.bind_accounts_created_before is not None:
                adopted = "Waldur- or IdP-created, or created before " + (
                    datetime.datetime.fromtimestamp(
                        self.bind_accounts_created_before, tz=datetime.timezone.utc
                    ).isoformat()
                )
            else:
                adopted = "only accounts Waldur or the identity provider created"
            logger.info("Chat accounts adopted: %s", adopted)
            logger.info(
                "Open WebUI shared keys: %s",
                sorted(self.shared_keys) if self.shared_keys is not None else "unset",
            )
        return self.ping(raise_exception=False)

    def list_components(self) -> list:
        """Return the configured component names (token meters)."""
        return list(self.backend_components.keys())

    # --- key lookup -------------------------------------------------------------

    @staticmethod
    def _alias_prefix(resource_backend_id: str) -> str:
        return f"{resource_backend_id}-"

    @staticmethod
    def _slot_pattern(resource_backend_id: str) -> re.Pattern:
        """Match only this resource's own slots.

        Used with ``fullmatch`` only, so the number is the whole tail, never a prefix:
        matching by prefix alone lets resource ``proj`` capture ``proj-extra-1``, so a
        pause or a terminate would fan out across resource boundaries. ``$`` would also
        let an alias with a trailing newline through, and the regex digit class takes
        digits from any script; neither is an alias this module writes.
        """
        return re.compile(rf"{re.escape(resource_backend_id)}-[0-9]+")

    def _slot_keys(self, resource_backend_id: str) -> dict:
        """Return ``{alias: record}`` for every key in the resource's slot pattern.

        Whoever made them: this is what the proxy's alias namespace holds, and so what a
        new slot must not collide with. ``/key/list`` narrows by substring server-side,
        which is not precise enough on its own, so the exact slot pattern is applied to
        what comes back.
        """
        pattern = self._slot_pattern(resource_backend_id)
        found = {}
        for record in self.litellm_client.list_keys(self._alias_prefix(resource_backend_id)):
            alias = record.get("key_alias")
            if isinstance(alias, str) and pattern.fullmatch(alias):
                found[alias] = record
        return found

    @staticmethod
    def _uuid_hex(value: str | None) -> str | None:
        """A resource UUID in the dashless hex form the stamp is written in.

        Waldur sends it dashed in a key command and bare in a resource's ``uuid``;
        compared as given, the same resource would read as two owners.
        """
        if not value:
            return None
        try:
            return uuid.UUID(str(value)).hex
        except ValueError:
            logger.warning("Resource UUID %r is not a UUID; stamping it as given", value)
            return str(value)

    @classmethod
    def _key_owner(cls, record: dict) -> str | None:
        """The resource UUID stamped on the key, or None when it carries none."""
        stamp = cls._key_metadata(record).get(META_KEY_RESOURCE)
        return str(stamp) if stamp else None

    @classmethod
    def _owns(
        cls, record: dict, resource_uuid: str | None, *, allow_legacy: bool = True
    ) -> bool:
        """Whether the key is the resource's, by its ownership stamp.

        A stamped key is the resource's when the stamp is ``resource_uuid``, or any
        stamp when the caller does not know the UUID: a create over a slot pattern that
        already holds keys stamped for another resource is refused, so outside a create
        a stamp in the pattern is the resource's own. An unstamped key minted before the
        stamp existed counts through its limit stamps (``allow_legacy``); a key with
        neither was made by someone else.
        """
        owner = cls._key_owner(record)
        if owner is not None:
            return resource_uuid is None or owner == resource_uuid
        if not allow_legacy:
            return False
        metadata = cls._key_metadata(record)
        return any(marker in metadata for marker in _LEGACY_KEY_MARKERS)

    def _resource_keys(
        self, resource_backend_id: str, resource_uuid: str | None = None
    ) -> dict:
        """Return ``{alias: record}`` for every key the resource owns.

        The slot pattern narrows the proxy's keys to the resource's aliases; the
        ownership stamp (``_owns``) then drops the ones the plugin did not mint for it.
        Every pause, budget, unblock and delete goes through here, so a key outside it
        is never touched.
        """
        return {
            alias: record
            for alias, record in self._slot_keys(resource_backend_id).items()
            if self._owns(record, resource_uuid)
        }

    def _keys_with_named(self, resource_backend_id: str, client_id: str) -> dict:
        """The resource's keys, plus the key a per-key command names if it is unstamped.

        A per-key command names an alias Waldur holds for this resource, and aliases are
        unique on the proxy, so the key at that alias is the resource's even when it was
        minted before any stamp and the membership pass has not stamped it yet. Without
        this, a delete of such a key would report it gone while it keeps serving. A key
        stamped for another resource stays out.
        """
        slot = self._slot_keys(resource_backend_id)
        named = slot.get(client_id)
        # The named key's own stamp says which resource the command is for, so its
        # siblings -- read for the resource's pause and limits -- are that resource's
        # only, not another offering's under the same backend id.
        owner = self._key_owner(named) if named is not None else None
        owned = {alias: record for alias, record in slot.items() if self._owns(record, owner)}
        if named is not None and owner is None:
            owned[client_id] = named
        return owned

    @classmethod
    def _sibling_owner(cls, records: dict) -> str | None:
        """The resource UUID the resource's keys are stamped with, when they agree on one."""
        owners = {owner for record in records.values() if (owner := cls._key_owner(record))}
        return owners.pop() if len(owners) == 1 else None

    def _provisioning_uuid(self, resource_backend_id: str) -> str | None:
        """The UUID parked by ``_provision`` for this backend id, if it is the one."""
        parked = self._provisioning
        if parked is None or parked[0] != resource_backend_id:
            return None
        return parked[1]

    @staticmethod
    def _token(record: dict) -> str | None:
        """Return the sha256 handle LiteLLM addresses a key by."""
        return record.get("token") or record.get("token_id")

    def list_resource_client_ids(self, resource_backend_id: str) -> list:
        """Return the client-ids (aliases) of every key a resource owns."""
        return sorted(self._resource_keys(resource_backend_id))

    @classmethod
    def _require_token(cls, alias: str, record: dict) -> str:
        """The key's hash, or an error: without it the key cannot be addressed."""
        token = cls._token(record)
        if not token:
            msg = f"LiteLLM returned no token handle for key {alias}"
            raise LiteLLMBackendError(msg)
        return token

    @staticmethod
    def _key_metadata(record: dict) -> dict:
        """A copy of the key's ``metadata``, safe to change and write back whole.

        Always written back whole, merged with what is there: whether ``/key/update``
        merges or replaces ``metadata``, a full dict leaves nothing behind.
        """
        metadata = record.get("metadata")
        return dict(metadata) if isinstance(metadata, dict) else {}

    def _current_metadata(self, token: str, record: dict) -> dict:
        """The key's metadata read again just before it is written back whole.

        ``/key/update`` replaces ``metadata``, so a write built from a listing taken
        earlier would drop whatever another command recorded since -- a key's own pause,
        say, which the next resource restore would then undo. Falls back to the listing
        when the proxy answers with no metadata to merge onto.
        """
        current = self.litellm_client.get_key(token)
        if isinstance(current, dict) and isinstance(current.get("metadata"), dict):
            return dict(current["metadata"])
        return self._key_metadata(record)

    @classmethod
    def _is_self_paused(cls, record: dict) -> bool:
        """Whether the key is paused on its own, rather than with its resource."""
        return bool(cls._key_metadata(record).get(META_KEY_PAUSED))

    @classmethod
    def _resource_pause_stamp(cls, record: dict) -> bool | None:
        """``META_RESOURCE_PAUSED`` on the key: None on a key written before it existed."""
        value = cls._key_metadata(record).get(META_RESOURCE_PAUSED)
        return None if value is None else bool(value)

    def _blocked_for_resource(self, record: dict, records: dict) -> bool:
        """Whether a blocked key was blocked by the agent for its resource's pause.

        Only such a key is the resource restore's to unblock: one blocked on the proxy
        by hand -- an operator shutting off a leaked key -- has to stay blocked. The
        stamp says which (``META_RESOURCE_PAUSED``).

        A key the plugin wrote before the stamp existed has none. It is read as blocked
        with its resource when it looks the way a resource pause left keys: every key of
        the resource not paused on its own is blocked, and none of them is stamped as
        blocked for another reason. A sibling stamped blocked for the resource does not
        break the rule, so a pause pass that stamped only some of an older agent's keys
        before it failed still reads the rest as paused. One blocked key beside serving
        siblings, or beside one stamped ``False``, is a hand-made block.
        """
        stamp = self._resource_pause_stamp(record)
        if stamp is not None:
            return stamp
        candidates = [other for other in records.values() if not self._is_self_paused(other)]
        return all(
            other.get("blocked") and self._resource_pause_stamp(other) is not False
            for other in candidates
        )

    def _block_for_resource(self, token: str, records: dict | None = None) -> bool:
        """Block a serving key for its resource's pause, stamping why in the same write.

        One ``/key/update`` for both, so the key is never blocked without the stamp
        that lets the restore lift it. A key already blocked is left as it is, for
        whatever reason it is blocked: stamping it would make the restore lift a block
        made by hand or after a failed rotation, and a write per cycle would widen the
        window in which a per-key pause from the other agent process -- which this
        process's lock does not cover -- is dropped by the metadata written back.

        The one exception is a blocked key written before the stamp existed: it is
        stamped once, with why it is blocked as ``_blocked_for_resource`` reads it
        against ``records`` (the resource's keys as listed before this pause). ``True``
        for an older agent's pause, so a sibling stamped later -- minted or rotated
        during the pause -- does not strand it; ``False`` for a hand block beside
        serving siblings, so the siblings this pause blocks do not make it read as
        paused with them at the restore.
        Returns False when the proxy no longer holds the key.
        """
        with _KEY_METADATA_LOCK:
            current = self.litellm_client.get_key(token)
            if not isinstance(current, dict):
                return False
            stamp = True
            if current.get("blocked"):
                if (
                    records is None
                    or self._resource_pause_stamp(current) is not None
                    or self._is_self_paused(current)
                ):
                    return True
                # Written before the stamp existed: record why it is blocked, judged
                # against the keys as they were before this pause blocked any.
                stamp = self._blocked_for_resource(current, records)
            metadata = {**self._key_metadata(current), META_RESOURCE_PAUSED: stamp}
            self.litellm_client.update_key(token, {"blocked": True, "metadata": metadata})
        return True

    def _stamp_serving(self, alias: str, record: dict, *, stamp: bool = False) -> None:
        """Record why a key written before the stamp existed is blocked or serving.

        ``stamp`` is whether its resource holds it: ``True`` only for a key an older
        agent blocked for the resource's pause.

        For a serving key: without it, an operator's first block of it on the proxy
        looks like a pause by an older agent (``_blocked_for_resource``) when it is the
        resource's only key, and the next restore would lift it. For a key the restore
        found blocked by hand: the verdict is kept, rather than judged again once its
        siblings no longer serve. Only the metadata is written, once per key, and only
        while the key is as it was listed; a failure is logged and the next restore
        tries again.
        """
        token = self._token(record)
        if not token:
            return
        try:
            with _KEY_METADATA_LOCK:
                current = self.litellm_client.get_key(token)
                if (
                    not isinstance(current, dict)
                    or bool(current.get("blocked")) != bool(record.get("blocked"))
                    or self._is_self_paused(current)
                    or self._resource_pause_stamp(current) is not None
                ):
                    return
                metadata = {**self._key_metadata(current), META_RESOURCE_PAUSED: stamp}
                self.litellm_client.update_key(token, {"metadata": metadata})
        except LiteLLMBackendError as exc:
            logger.warning("Unable to record why key %s is blocked or serving: %s", alias, exc)

    def _lift_resource_block(self, token: str, alias: str, records: dict) -> bool:
        """Unblock a key its resource's pause blocked; False when the proxy lost it.

        Read again under the lock first: a per-key pause or a hand-made block landing
        since the listing must stay, and was Waldur's or the operator's to make.
        """
        with _KEY_METADATA_LOCK:
            current = self.litellm_client.get_key(token)
            if not isinstance(current, dict):
                return False
            if self._is_self_paused(current) or not self._blocked_for_resource(
                current, {**records, alias: current}
            ):
                return True
            metadata = {**self._key_metadata(current), META_RESOURCE_PAUSED: False}
            self.litellm_client.update_key(token, {"blocked": False, "metadata": metadata})
        return True

    def _hold_if_paused_since(self, resource_backend_id: str, alias: str) -> None:
        """Block a key just minted live when its resource was paused meanwhile.

        The pause state is read before ``/key/generate``, and a resource pause landing
        between the two lists the keys without the new one, so it would serve on a
        paused resource until the next status pass. Read again now, with the new key
        left out of the evidence -- it is the one serving. A failed read is logged: the
        key is minted, and failing here would strand it unreported.
        """
        try:
            records = self._resource_keys(resource_backend_id)
            record = records.pop(alias, None)
            if record is None or record.get("blocked"):
                return
            if not self._resource_is_paused(resource_backend_id, records):
                return
            token = self._require_token(alias, record)
            self._block_for_resource(token)
        except BackendError:
            logger.exception("Unable to check whether key %s's resource was paused", alias)
            return
        logger.warning(
            "Resource %s was paused while key %s was minted; blocked it", resource_backend_id, alias
        )

    def _mapped_limits(
        self, limits: dict | None, spending_limits: dict | None = None
    ) -> dict:
        """The limits the proxy has a field for, by Waldur component name (``_BUDGET_NAMES``).

        ``limits`` is flat, ``{component: amount}``, as a resource's limit-based
        components and a key's month limits come. ``spending_limits`` is per period,
        ``{component: {period: amount}}``; only the components metered by the proxy's
        spend reach it, the tightest of them per period, and only the periods it has a
        window for (``_SPEND_LIMITS``).
        """
        mapped = {
            name: value
            for name, value in (limits or {}).items()
            if name in _LIMIT_FIELDS and value is not None
        }
        for component, periods in (spending_limits or {}).items():
            if component not in self.spend_components:
                continue
            for period, amount in periods.items():
                name = _SPEND_LIMITS.get(period)
                if name is not None and amount is not None:
                    mapped[name] = amount if name not in mapped else min(mapped[name], amount)
        return mapped

    def _key_own_limits(self, limits: dict | None, spending_limits: dict | None) -> dict:
        """A key's own limits from its command: per period where Waldur sends them.

        A Waldur with per-period key limits sends them as ``spending_limits`` and the
        month alone again as ``limits``; ``spending_limits`` is the whole of it then.
        One without sends ``limits`` only, where a 0 means no limit of the key's own.
        """
        if spending_limits is None:
            return self._mapped_limits(limits)
        monthly = {
            component: periods["month"]
            for component, periods in spending_limits.items()
            if periods.get("month") is not None
        }
        return self._mapped_limits(monthly, spending_limits)

    def _resource_budget_limits(
        self, records: dict, limits: dict | None, spending_limits: dict | None
    ) -> dict:
        """The resource's limits for its keys, keeping its spending limits when not given.

        ``spending_limits`` None means they are not at hand -- an order carries the
        limit-based components only, and a listing from a client that predates the
        field leaves them out -- so the ones last stamped on the keys stay.
        """
        mapped = self._mapped_limits(limits, spending_limits)
        if spending_limits is None:
            stamped = self._resource_limits_from_records(records)
            mapped.update(
                {name: value for name, value in stamped.items() if name in _SPEND_LIMITS.values()}
            )
        return mapped

    def _resource_is_paused(self, resource_backend_id: str, records: dict) -> bool:
        """Whether the resource itself is paused, as opposed to some of its keys.

        Used so a key minted onto -- or re-applied to -- a paused resource lands
        blocked rather than silently un-pausing it and serving traffic past its quota.

        A key can be blocked for two reasons now: its resource is paused, or it was
        paused on its own (``_is_self_paused``). Only the first says anything about
        the resource.
        """
        if resource_backend_id in self._paused_resources:
            return True
        # A key paused on its own says nothing about the resource -- not even its
        # stamp, which a restore leaves as the resource's pause wrote it.
        candidates = [record for record in records.values() if not self._is_self_paused(record)]
        if any(
            record.get("blocked") and self._resource_pause_stamp(record) for record in candidates
        ):
            # The agent blocked a key for this resource's pause and has not lifted it.
            return True
        # Without the record above (another instance paused it, or the agent
        # restarted since), the keys are the evidence: every key not paused on its own
        # is blocked. A key stamped as not blocked for its resource -- blocked by hand,
        # or after a failed rotation -- is no evidence either way. No key left to
        # judge by means not paused.
        blocked = [
            bool(record.get("blocked"))
            for record in candidates
            if not (record.get("blocked") and self._resource_pause_stamp(record) is False)
        ]
        return bool(blocked) and all(blocked)

    # --- provisioning -----------------------------------------------------------

    def _pre_create_resource(
        self, waldur_resource: WaldurResource, user_context: dict | None = None
    ) -> None:
        del waldur_resource, user_context  # no prerequisite setup

    def _client_id(self, waldur_resource: WaldurResource) -> str:
        return str(getattr(waldur_resource.uuid, "hex", waldur_resource.uuid))

    def _refuse_foreign_keys(
        self, backend_id: str, resource_uuid: str, *, restore: bool
    ) -> None:
        """Refuse to provision over keys in the slot pattern that are not this resource's.

        Runs before anything is registered. A key the plugin did not mint for this
        resource -- a hand-made one whose stem the resource was named after, or a key
        of another resource that got the same backend id -- would otherwise be pruned
        right after when Waldur lists other keys for the resource, and adopted when it
        lists none or cannot be read: its budget rewritten, blocked and unblocked with
        the resource, and deleted when it is terminated.
        Keys stamped with this resource's UUID are the residue of an interrupted
        create and pass: the prune clears the ones Waldur does not hold, when Waldur lists
        any keys for the resource at all. On a restore, unstamped keys minted
        before the stamp existed are the resource's own and pass too.
        """
        foreign = sorted(
            alias
            for alias, record in self._slot_keys(backend_id).items()
            if not self._owns(record, resource_uuid, allow_legacy=restore)
        )
        if not foreign:
            return
        # The aliases go to the agent's log only: the order's error is shown to the
        # person who ordered it, and the keys are not theirs.
        logger.warning(
            "Refusing to provision resource %s under backend id %s: the proxy holds "
            "key(s) %s in its slot pattern that were not minted for it",
            resource_uuid,
            backend_id,
            ", ".join(foreign),
        )
        msg = (
            f"Backend id {backend_id!r} is already used by {len(foreign)} key(s) on the "
            "LiteLLM proxy that do not belong to this resource. Order it under another "
            "name (or project, where the project's name is used), or set "
            "resource_backend_id_source: uuid on the offering"
        )
        raise LiteLLMBackendError(msg)

    def _provision(
        self, backend_id: str, waldur_resource: WaldurResource, *, restore: bool = False
    ) -> BackendResourceInfo:
        """Register the resource without minting keys.

        The core generates the keys separately (``generate_resource_keys``) and pushes
        each to Waldur, so nothing secret travels in ``backend_metadata``.
        """
        resource_uuid = str(self._uuid_hex(self._client_id(waldur_resource)))
        self._refuse_foreign_keys(backend_id, resource_uuid, restore=restore)
        self._provisioning = (backend_id, resource_uuid)
        limits = waldur_resource.limits.to_dict() if waldur_resource.limits else {}
        # Handed to the keys minted right after this, so a resource does not spend its
        # first cycle on the offering-wide defaults alone.
        self._pending_limits = (
            backend_id,
            self._mapped_limits(
                limits, resource_spending_limits(waldur_resource) or {}
            ),
        )
        logger.info("Registered LiteLLM resource %s", waldur_resource.uuid)
        return BackendResourceInfo(
            backend_id=backend_id,
            limits=limits,
            backend_metadata={},
            # The chat URL is the offering's, not the proxy's, so it is only surfaced
            # when the operator has actually named one -- otherwise the portal would
            # advertise a chat surface that does not exist for this offering.
            endpoints=self._endpoints(),
        )

    def _endpoints(self) -> list:
        """Access endpoints to surface on the resource in the portal."""
        endpoints = [{"name": "OpenAI API", "url": f"{self.api_url}/v1"}]
        if self.openwebui_url:
            endpoints.append({"name": "Chat", "url": self.openwebui_url})
        return endpoints

    def create_resource_with_id(
        self,
        waldur_resource: WaldurResource,
        resource_backend_id: str,
        user_context: dict | None = None,
    ) -> BackendResourceInfo:
        """Register the resource under the agent-supplied backend id.

        This is the method the order processor actually calls (it derives the
        backend_id from the resource and passes it in), so provisioning lives here.

        With ``resource_backend_id_source: uuid`` the slug-derived id the processor
        passes is replaced by the resource UUID; the processor records whatever
        comes back as the backend id. A restore passes the resource's existing
        backend id, which is kept as it is: switching the setting on must not move a
        resource that was already provisioned under its slug.
        """
        del user_context
        backend_id = resource_backend_id
        restore = bool(waldur_resource.backend_id) and (
            resource_backend_id == waldur_resource.backend_id
        )
        if self.backend_id_source == BACKEND_ID_SOURCE_UUID and not restore:
            backend_id = self._client_id(waldur_resource)
            logger.info(
                "Using resource UUID %s as backend id instead of %s",
                backend_id,
                resource_backend_id,
            )
        return self._provision(backend_id, waldur_resource, restore=restore)

    def create_resource(
        self, waldur_resource: WaldurResource, user_context: dict | None = None
    ) -> BackendResourceInfo:
        """Register the resource with backend_id = resource UUID (direct calls/tests)."""
        del user_context
        return self._provision(self._client_id(waldur_resource), waldur_resource)

    def pull_resource(self, waldur_resource: WaldurResource) -> BackendResourceInfo | None:
        """Claim the resource's unstamped keys from Waldur, then report whether it exists.

        Every pass and every create of a resource with a backend id starts here, so
        keys an older agent minted are stamped before anything decides by them: the
        existence check, the status pass's pause, the limits sync. A hand-made key
        Waldur does not hold stays out, so it cannot make a resource look provisioned
        and skip the create refusal.

        A resource whose keys are managed one by one is reported as existing, keys or
        not. On such an offering a resource starts with no keys and a manager can
        delete every one of them, so the keys say nothing about whether it exists.
        Reading "no keys" as "missing" drops it from the membership sync: its members
        get no LiteLLM user or chat account, departed members keep theirs, and its
        limits are not mirrored.

        The key-based answer stays for every other offering, where ``None`` is what
        makes the order processor re-provision a restored resource's keys. Here a
        re-provision mints none (``_provision_resource_api_keys``) and
        ``create_resource_with_id`` only registers, so "existing" loses nothing.
        An ERRED or TERMINATING resource keeps it too; see ``exists_without_keys``.
        """
        # Imported here: the core module imports the backend package at load time.
        from waldur_site_agent.common.resource_api_keys import (  # noqa: PLC0415
            exists_without_keys,
        )

        if waldur_resource.backend_id and self.waldur_rest_client is not None:
            try:
                self._claim_waldur_keys(waldur_resource, self.waldur_rest_client)
            except BackendError:
                if self.strict_pull_requested():
                    raise
                logger.exception(
                    "Unable to claim the keys of resource %s", waldur_resource.uuid
                )
        if exists_without_keys(waldur_resource):
            backend_id = waldur_resource.backend_id
            try:
                return self._resource_info(backend_id)
            except Exception:
                if self.strict_pull_requested():
                    raise
                logger.exception("Error while pulling resource [%s]", backend_id)
                return None
        if waldur_resource.backend_id:
            self._pulling = (
                str(waldur_resource.backend_id),
                str(self._uuid_hex(self._client_id(waldur_resource))),
            )
        try:
            return super().pull_resource(waldur_resource)
        finally:
            self._pulling = None

    def _pull_backend_resource(self, resource_backend_id: str) -> BackendResourceInfo | None:
        """Report the resource as existing when it owns at least one key.

        The order processor calls ``pull_resource`` before (re)creating a resource that
        already carries a ``backend_id``. Without this the base goes through
        ``UnknownClient`` (always ``None``) and the processor re-provisions a resource
        that is already there. An offering that manages keys one by one does not get
        here; see ``pull_resource``.
        """
        pulling = self._pulling
        resource_uuid = (
            pulling[1] if pulling is not None and pulling[0] == resource_backend_id else None
        )
        if self._resource_keys(resource_backend_id, resource_uuid):
            return self._resource_info(resource_backend_id)
        return None

    def _resource_info(self, resource_backend_id: str) -> BackendResourceInfo:
        """The resource with its members, for a resource already known to exist."""
        try:
            # The membership processor diffs this against the project team to work
            # out who to add and who has gone stale.
            users = self.list_resource_users(resource_backend_id)
        except BackendError:
            if self.strict_pull_requested():
                # The teardown reads an empty member list as "no association here"
                # and releases the account; it has to see the failure instead.
                raise
            # Existence is decided before this, so a failed ``/user/list`` must not
            # read as "resource missing": ``pull_resource`` swallows the error and the
            # order processor answers ``None`` by re-creating a live resource, minting
            # a second full set of keys for it. An empty member list only makes the
            # next membership pass re-add the members, which is idempotent.
            logger.exception(
                "Unable to list the users of resource %s; reporting it as existing "
                "with no members rather than as missing",
                resource_backend_id,
            )
            users = []
        return BackendResourceInfo(backend_id=resource_backend_id, users=users)

    def recreate_missing_resource(self, waldur_resource: WaldurResource) -> bool:
        """No automatic recreation.

        The agent does not keep key material — LiteLLM hashes it and Waldur holds the
        only copy — so a key that vanished from the proxy cannot be restored, only
        replaced. Replacement is portal-driven (rotate mints a new one and reports it),
        so a forced sync reports state instead of minting behind the user's back.
        """
        backend_id = waldur_resource.backend_id
        if backend_id and not self._resource_keys(backend_id):
            logger.warning(
                "Resource %s has no keys on the LiteLLM proxy; rotate from the portal "
                "to mint a replacement.",
                waldur_resource.uuid,
            )
        return False

    # --- key management (agent-driven, proxy-minted) ----------------------------

    def generate_resource_keys(
        self, resource_backend_id: str, count: int = _DEFAULT_KEY_COUNT
    ) -> Iterator[dict]:
        """Mint ``count`` new keys, yielding each as soon as the proxy accepts it.

        Aliases are ``<resource_backend_id>-<n>``, numbered past whatever the resource
        already has so a re-run never collides with a live key — and LiteLLM rejects a
        duplicate alias outright, so a colliding slot would fail the whole cycle rather
        than quietly overwrite.

        On a paused resource the new keys are minted ``blocked``: a live key added to a
        paused resource un-pauses it in practice and serves traffic past its quota.

        Yields rather than returning a list so the caller reports each key before the
        next is minted. Minting all of them first strands any key created before a
        mid-loop failure — live at the proxy, with no row in Waldur to rotate it by.

        Each key is stamped with every model (``["*"]``), the list it is minted with:
        without the stamp, a key minted before the offering named its ``models`` would
        keep calling every model the proxy serves.
        """
        resource_uuid = self._provisioning_uuid(resource_backend_id)
        taken = self._slot_keys(resource_backend_id)
        existing = {
            alias: record for alias, record in taken.items() if self._owns(record, resource_uuid)
        }
        blocked = self._resource_is_paused(resource_backend_id, existing)
        limits = self._take_pending_limits(resource_backend_id)
        metadata: dict = {META_RESOURCE_LIMITS: limits}
        self._stamp_owner(metadata, existing, resource_uuid)
        # Every alias in the pattern is skipped, the resource's or not: the proxy
        # refuses a duplicate alias outright.
        free = self._free_aliases(resource_backend_id, set(taken))
        for _ in range(count):
            alias = next(free)
            response = self._mint(
                alias,
                blocked=blocked,
                limits=limits,
                metadata={
                    **metadata,
                    META_KEY_MODELS: [ALL_MODELS],
                    META_RESOURCE_PAUSED: blocked,
                },
            )
            logger.info("Generated LiteLLM key %s (blocked=%s)", alias, blocked)
            if not blocked:
                self._hold_if_paused_since(resource_backend_id, alias)
            yield {"client_id": alias, "api_key": response["key"]}

    def _free_aliases(self, resource_backend_id: str, taken: set) -> Iterator[str]:
        """The resource's slots in order, skipping those in ``taken``."""
        prefix = self._alias_prefix(resource_backend_id)
        slot = 1
        while True:
            alias = f"{prefix}{slot}"
            slot += 1
            if alias not in taken:
                yield alias

    def _take_pending_limits(self, resource_backend_id: str) -> dict:
        """Consume the limits parked by ``_provision`` for this resource, if any, mapped."""
        pending = self._pending_limits
        if pending is None or pending[0] != resource_backend_id:
            return {}
        self._pending_limits = None
        return pending[1]

    def _backstop_fields(self, limits: dict) -> dict:
        """The full target state of a key's backstop fields for these limits.

        Every field is always present, ``None`` where there is to be no cap, because
        this is a reconciliation target and not a patch. Emitting only the fields the
        resource currently carries makes the backstop one-way: drop ``tpm`` from a
        resource's limits and the old ``tpm_limit`` stays on every key forever,
        throttling it by a limit Waldur no longer holds and which no later cycle can
        clear. A ``None`` here is sent to ``/key/update`` and removes the cap.

        The resource's own limit wins; the offering-wide default is what a field falls
        back to, so clearing a resource limit returns the key to the offering default
        rather than to no cap at all.
        """
        # What a field falls back to when the resource does not set that limit. There
        # is no offering-wide budget, so max_budget falls back to no cap.
        defaults = {
            "max_budget": None,
            "tpm_limit": self.default_tpm_limit,
            "rpm_limit": self.default_rpm_limit,
        }
        fields: dict = {}
        for name, field in _LIMIT_FIELDS.items():
            value = limits.get(name)
            fields[field] = defaults[field] if value is None else value
        # A month spending limit is the same budget as a limit-based ``token_cost``.
        month = limits.get(_SPEND_LIMITS["month"])
        if month is not None:
            budget = fields["max_budget"]
            fields["max_budget"] = month if budget is None else min(budget, month)
        # Only meaningful alongside a budget, and a stale duration on a key that no
        # longer has one would outlive the budget it belonged to.
        fields["budget_duration"] = (
            self.budget_duration if fields["max_budget"] is not None else None
        )
        # ``[]`` where there is no window, so a removed one is cleared too.
        fields["budget_limits"] = [
            {"max_budget": limits[_SPEND_LIMITS[period]], "budget_duration": duration}
            for period, duration in BUDGET_WINDOWS.items()
            if limits.get(_SPEND_LIMITS[period]) is not None
        ]
        return fields

    @staticmethod
    def _windows(value: object) -> list:
        """A key's ``budget_limits`` as ``[(duration, amount)]``, to compare with a target."""
        if not isinstance(value, list):
            return []
        return sorted(
            (str(window.get("budget_duration")), float(window.get("max_budget") or 0.0))
            for window in value
            if isinstance(window, dict)
        )

    @classmethod
    def _fields_match(cls, record: dict, fields: dict) -> bool:
        """Whether the key already carries these backstop fields."""
        return all(
            cls._windows(record.get(field)) == cls._windows(value)
            if field == "budget_limits"
            else record.get(field) == value
            for field, value in fields.items()
        )

    @staticmethod
    def _awaiting_reset(record: dict) -> bool:
        """Whether a window of the key has passed its reset and the proxy has not reset it yet.

        The proxy resets an expired window from a job that runs every ten minutes or
        so, and until then counts the old window's spend. Any ``budget_limits`` write
        sets each window's reset to the next one from now while keeping that spend:
        written at 00:03, a key that spent its day's budget yesterday would be refused
        until the following midnight -- a week, for a weekly window. The windows are
        left as they are until the job has run; the next write puts them right.
        """
        now = datetime.datetime.now(tz=datetime.timezone.utc)
        for window in record.get("budget_limits") or []:
            reset_at = window.get("reset_at") if isinstance(window, dict) else None
            if not reset_at:
                continue
            try:
                moment = datetime.datetime.fromisoformat(str(reset_at).replace("Z", "+00:00"))
            except ValueError:
                continue
            if moment.tzinfo is None:
                moment = moment.replace(tzinfo=datetime.timezone.utc)
            if moment <= now:
                return True
        return False

    @classmethod
    def _key_update_fields(cls, record: dict, fields: dict) -> dict:
        """``fields`` for a ``/key/update``, without a ``budget_duration`` the key carries.

        The proxy moves ``budget_reset_at`` to the next reset whenever an update names a
        ``budget_duration``. On the 1st, before its reset job has run, that would skip
        the month's reset and leave the key last month's spend: so it is only sent when
        it changes.

        ``budget_limits`` moves every window's reset the same way, so it is only sent
        when a window changes, and not while one awaits its reset (``_awaiting_reset``).
        A key that has no window and is to have none is never sent the field, which a
        proxy that predates windows may not take.
        """
        dropped = set()
        if record.get("budget_duration") == fields.get("budget_duration"):
            dropped.add("budget_duration")
        if "budget_limits" in fields:
            if cls._windows(record.get("budget_limits")) == cls._windows(fields["budget_limits"]):
                dropped.add("budget_limits")
            elif cls._awaiting_reset(record):
                logger.info(
                    "Leaving the budget windows of key %s as they are until the proxy "
                    "has reset the one past its reset time",
                    record.get("key_alias"),
                )
                dropped.add("budget_limits")
        return {field: value for field, value in fields.items() if field not in dropped}

    def _limits_from_records(self, records: dict) -> dict:
        """Read the backstop back off the keys the proxy already holds.

        A rotation mints a replacement without ever seeing Waldur's limits -- it is
        handed a client_id, not a resource -- so without this the new key comes back
        with no ``max_budget`` while its siblings keep theirs. ``sync_resource_limits``
        would repair it, but only on the next membership_sync pass, leaving an
        uncapped key in circulation for up to a reporting period. The existing keys
        are the authority that is actually in hand here.
        """
        limits: dict = {}
        # A window's name by its duration: ``1d`` is ``spend/day``.
        window_names = {
            duration: _SPEND_LIMITS[period] for period, duration in BUDGET_WINDOWS.items()
        }
        for record in records.values():
            if not isinstance(record, dict):
                continue
            for name, field in _LIMIT_FIELDS.items():
                value = record.get(field)
                if name not in limits and value is not None:
                    limits[name] = value
            for window in record.get("budget_limits") or []:
                if not isinstance(window, dict) or window.get("max_budget") is None:
                    continue
                window_name = window_names.get(str(window.get("budget_duration")))
                if window_name is not None and window_name not in limits:
                    limits[window_name] = window["max_budget"]
        return limits

    def _resource_limits_from_records(self, records: dict) -> dict:
        """The resource's limits as the last reconciliation stamped them on its keys.

        A key minted between two reconciliations has no other source: the per-key
        command carries the key's own limits, not its resource's. Keys minted before
        the stamp existed fall back to their backstop fields.
        """
        for record in records.values():
            stamped = self._key_metadata(record).get(META_RESOURCE_LIMITS)
            if isinstance(stamped, dict):
                return dict(stamped)
        return self._limits_from_records(records)

    def _waldur_or_stamped_limits(
        self,
        records: dict,
        resource_limits: dict | None,
        resource_spending_limits: dict | None = None,
    ) -> dict:
        """The resource's limits for a key being minted or rotated.

        Waldur's, when the core read them, win over the ones the last reconciliation
        stamped on the resource's keys: Waldur is the authority, the stamp lags a limit
        change by up to a membership-sync period, and a key that was its resource's
        only one leaves no sibling to read a stamp from. Without either (an older
        core, or a read that carried none) the stamp is used.

        ``resource_limits`` are the limit-based components, ``resource_spending_limits``
        the resource's day/week/month windows. Each part Waldur did not send stays as
        last stamped (``_resource_budget_limits``); ``{}`` is a resource with no windows
        and clears them.
        """
        if resource_limits is None and resource_spending_limits is None:
            return self._resource_limits_from_records(records)
        if resource_limits is None:
            # The windows from Waldur, the flat limits as stamped.
            resource_limits = {
                name: value
                for name, value in self._resource_limits_from_records(records).items()
                if name in _LIMIT_FIELDS
            }
        return self._resource_budget_limits(records, resource_limits, resource_spending_limits)

    @staticmethod
    def _tighter_limits(key_limits: dict, resource_limits: dict) -> dict:
        """The limit each proxy field enforces: the tighter of the key's and the resource's.

        Both map a name of ``_BUDGET_NAMES`` (``token_cost``, ``tpm``, ``rpm`` and the
        spending limits on the proxy's spend, per period) to a value.
        The result is what ``_backstop_fields`` turns into the key's proxy fields; a
        name neither side limits is left out, so the field falls back to the
        offering-wide default.

        In ``key_limits`` a 0 means the key has no limit of its own (the per-key
        contract), so it never wins over the resource's. In ``resource_limits`` a 0
        stays a cap of 0, as it always has on this plugin.

        Each value is read as a finite number first (``_finite_limit``): a decimal
        string compared with a number, or two strings compared with each other, would
        not pick the tighter one -- ``"9" < "10"`` is False.
        """
        combined: dict = {}
        for name in _BUDGET_NAMES:
            own = _finite_limit(name, key_limits.get(name))
            if not own:
                own = None
            shared = _finite_limit(name, resource_limits.get(name))
            if own is None:
                value = shared
            elif shared is None:
                value = own
            else:
                value = min(own, shared)
            if value is not None:
                combined[name] = value
        return combined

    def _key_fields(
        self,
        own_limits: dict,
        resource_limits: dict,
        chat_spend: dict,
        carried: dict | None = None,
    ) -> tuple[dict, dict]:
        """The key's backstop fields with its holder's chat taken off, and the amounts taken.

        Waldur counts a key's usage as its API spend plus its holder's chat, but the proxy
        checks ``max_budget`` against the key's own spend only: chat arrives on Open
        WebUI's shared key. Writing the budget net of the chat already made this month
        lets the proxy refuse the key once the two together reach the limit. Never below
        0, which refuses the key's next call. A key with no budget has nothing taken off.

        Each window is netted the same way, of the chat in its own period:
        ``chat_spend`` is ``{period: spend}`` for ``month`` and the ``BUDGET_WINDOWS``.
        The amounts taken come back the same way, the periods with none left out.

        ``carried`` is the spend a rotation carried into the key's windows
        (``_carried_windows``), ``{period: spend}``: taken off too, but not returned as
        chat.
        """
        fields = self._backstop_fields(self._tighter_limits(own_limits, resource_limits))
        taken: dict = {}
        month = chat_spend.get("month")
        if month and fields["max_budget"] is not None:
            fields["max_budget"] = max(0.0, round(fields["max_budget"] - month, 6))
            taken["month"] = month
        periods = {duration: period for period, duration in BUDGET_WINDOWS.items()}
        for window in fields["budget_limits"]:
            period = periods[window["budget_duration"]]
            spend = chat_spend.get(period)
            if spend:
                window["max_budget"] = max(0.0, round(window["max_budget"] - spend, 6))
                taken[period] = spend
            spent_before = (carried or {}).get(period)
            if spent_before:
                window["max_budget"] = max(0.0, round(window["max_budget"] - spent_before, 6))
        return fields, taken

    @classmethod
    def _carried_windows(cls, metadata: dict) -> dict:
        """``{period: spend}`` a rotation carried into the key's windows, still current.

        An entry whose window has since reset is ignored: the new window starts at 0.
        """
        carried = metadata.get(META_CARRIED_WINDOWS)
        if not isinstance(carried, dict):
            return {}
        starts = cls._chat_period_starts()
        current: dict = {}
        for period, entry in carried.items():
            if period not in BUDGET_WINDOWS or not isinstance(entry, dict):
                continue
            if entry.get("since") != starts[period]:
                continue
            try:
                spend = float(entry.get("spend") or 0.0)
            except (TypeError, ValueError):
                continue
            if spend > 0:
                current[period] = spend
        return current

    def _slot_window_spend(self, alias: str, starts: dict) -> dict | None:
        """``{period: spend}`` of the slot's API usage in its current day and week windows.

        Read per alias, which every key of the slot shares and the proxy keeps for a
        deleted key, so it covers the keys earlier rotations deleted too. ``None`` when
        the spend API cannot be read.
        """
        client = self.usage_client
        if client is None:
            if self._window_usage_client is None:
                self._window_usage_client = LiteLLMUsageClient(self.backend_settings)
            client = self._window_usage_client
        periods = {period: starts[period] for period in BUDGET_WINDOWS}
        try:
            rows = client.get_usage_rows(min(periods.values()), starts["day"])
        except BackendError:
            logger.exception("Unable to read the window spend of key %s", alias)
            return None
        spend: dict = {}
        for row in rows:
            if row.get("key_alias") != alias:
                continue
            day = str(row.get("date") or "")
            for period, start in periods.items():
                if day >= start:
                    spend[period] = round(spend.get(period, 0.0) + row["token_cost"], 6)
        return {period: amount for period, amount in spend.items() if amount}

    @staticmethod
    def _month_spend(record: dict) -> float | None:
        """The key's spend this month, to carry into its replacement; ``None`` if none.

        Only while the key's budget period is current: on the 1st, before the proxy's
        reset job has run, ``spend`` is still last month's, and the replacement would
        carry it through the whole new month.
        """
        try:
            spend = float(record.get("spend") or 0.0)
        except (TypeError, ValueError):
            return None
        reset_at = record.get("budget_reset_at")
        if spend <= 0 or not reset_at:
            return None
        try:
            moment = datetime.datetime.fromisoformat(str(reset_at).replace("Z", "+00:00"))
        except ValueError:
            return None
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=datetime.timezone.utc)
        if moment <= datetime.datetime.now(tz=datetime.timezone.utc):
            return None
        return spend

    @staticmethod
    def _recorded_chat(metadata: dict) -> dict:
        """The chat last taken off the key's budgets, ``{period: spend}``."""
        recorded: dict = {}
        month = float(metadata.get(META_HOLDER_CHAT) or 0.0)
        if month:
            recorded["month"] = month
        windows = metadata.get(META_HOLDER_CHAT_WINDOWS)
        if isinstance(windows, dict):
            recorded.update(
                {
                    period: float(spend)
                    for period, spend in windows.items()
                    if period in BUDGET_WINDOWS and spend
                }
            )
        return recorded

    @classmethod
    def _chat_deduction(cls, alias: str, chat_spend: dict | None, metadata: dict) -> dict:
        """What to take off the key's budgets: its holder's chat, or the last amounts taken.

        ``chat_spend`` is ``None`` when it could not be read. Falling back to no deduction
        would hand a key its holder's chat back as budget until the next pass.
        """
        if chat_spend is None:
            return cls._recorded_chat(metadata)
        return {
            period: round(spend, 6) for period, spend in chat_spend.get(alias, {}).items() if spend
        }

    @staticmethod
    def _record_chat_deduction(metadata: dict, deduction: dict) -> None:
        """Note the deductions on the key, and only those there are to note."""
        if deduction.get("month"):
            metadata[META_HOLDER_CHAT] = deduction["month"]
        else:
            metadata.pop(META_HOLDER_CHAT, None)
        windows = {period: spend for period, spend in deduction.items() if period in BUDGET_WINDOWS}
        if windows:
            metadata[META_HOLDER_CHAT_WINDOWS] = windows
        else:
            metadata.pop(META_HOLDER_CHAT_WINDOWS, None)

    def _holder_chat_spend(self, resource_backend_id: str) -> dict | None:
        """``{alias: {period: spend}}``: each key's holder's chat, ``None`` if unreadable.

        Per period: the month, and the day and week the key's windows cover. The holder
        is whoever the key's alias is stamped on (``META_KEY``), the same person the usage
        report bills the key's chat to. Only the days their address belonged to this
        resource count, as in the report: chat from before they moved here is billed to the
        resource they left, so taking it off this key would refuse the key at an amount
        Waldur does not show. Only read when the resource has holders, so an offering whose
        chat runs by membership never asks.
        """
        if self.usage_client is None:
            return {}
        try:
            holders = {}
            for email, record in self._resource_user_records(resource_backend_id).items():
                metadata = self._user_metadata(record)
                if metadata.get(META_KEY):
                    holders[email] = (str(metadata[META_KEY]), ownership.periods_of(metadata))
            if not holders:
                return {}
            # Read once, so the periods and the rows they are cut from agree at midnight.
            starts = self._chat_period_starts()
            by_user = self._chat_spend_by_user(starts)
        except BackendError:
            logger.exception(
                "Unable to read the chat spend of resource %s's key holders; keeping the "
                "amounts last taken off their keys' budgets",
                resource_backend_id,
            )
            return None
        spend: dict = {}
        for email, (alias, periods) in holders.items():
            for day, amount in by_user.get(email, {}).items():
                # A row with no day goes to the current owner's month, as in the report.
                if day:
                    owner = ownership.owner_on(periods, day)
                else:
                    owner = ownership.current_owner(periods)
                if not amount or owner != resource_backend_id:
                    continue
                totals = spend.setdefault(alias, {})
                for name, start in starts.items():
                    if (day >= start) if day else name == "month":
                        totals[name] = totals.get(name, 0.0) + amount
        return spend

    @staticmethod
    def _chat_period_starts() -> dict:
        """``{period: YYYY-MM-DD}``: the first day of this month and of the ``BUDGET_WINDOWS``.

        Today, and the week from Monday, which can reach into last month.
        """
        today = datetime.datetime.now(tz=datetime.timezone.utc).date()
        return {
            "month": today.replace(day=1).isoformat(),
            "week": (today - datetime.timedelta(days=today.weekday())).isoformat(),
            "day": today.isoformat(),
        }

    def _chat_spend_by_user(self, starts: dict) -> dict:
        """``{email: {day: spend}}`` of chat on the proxy, cached for part of a pass.

        From the start of the earliest of ``starts`` (``_chat_period_starts``) to today.
        One spend-API walk covers every resource, so the membership pass, which asks per
        resource, makes it once. Raises ``BackendError`` when the proxy cannot be read.
        """
        if self.usage_client is None:
            return {}
        period = (min(starts.values()), starts["day"])
        now = time.monotonic()
        cached = self._chat_spend_cache
        if cached is not None and cached[1] == period and now - cached[0] < _USER_CACHE_TTL:
            return cached[2]
        spend = chat_spend_by_user(
            self.usage_client.get_user_usage_rows(*period), self.shared_keys
        )
        self._chat_spend_cache = (now, period, spend)
        return spend

    def _key_models(self, allowed_models: list | None) -> list:
        """The ``models`` to write on a key for the list Waldur sent.

        The proxy reads an empty ``models`` as every model, so the empty list Waldur
        sends for "no models" is written as ``[NO_MODELS]``. Waldur sends it when the
        key's own models are all switched off on its resource or retired from the
        offering, and the key must stop calling them. A name the offering does not
        serve is refused, since the contract has a backend raise rather than accept a
        setting it cannot honour.

        ``*`` stands for every model only alone: beside other names it is not a model
        name, and an unrestricted offering would write it onto the key as one -- where
        the proxy may read it as every model while Waldur shows a narrower list.
        """
        if allowed_models is None or list(allowed_models) == [ALL_MODELS]:
            return list(self.models)
        if not allowed_models:
            return [NO_MODELS]
        names = [str(model) for model in allowed_models]
        if ALL_MODELS in names:
            msg = (
                f"{ALL_MODELS!r} stands for every model only on its own, not beside "
                f"{', '.join(name for name in names if name != ALL_MODELS)}"
            )
            raise BackendError(msg)
        if self.models:
            outside = [name for name in names if name not in self.models]
            if outside:
                msg = (
                    f"The offering does not serve {', '.join(outside)}; a key can only "
                    f"be allowed models from {', '.join(self.models)}"
                )
                raise BackendError(msg)
        return names

    @staticmethod
    def _models_stamp(allowed_models: list | None) -> list:
        """The key's model list as Waldur sent it, for ``META_KEY_MODELS``."""
        if allowed_models is None:
            return [ALL_MODELS]
        return [str(model) for model in allowed_models]

    def _reconciled_models(self, record: dict) -> list | None:
        """The ``models`` a key should carry now, or None when it already does.

        A key's list was resolved against the offering's ``models`` when it was last
        written, and Waldur sends no update when the offering drops a model, so a
        model taken off the offering would stay callable on the key. It is resolved
        again from the list Waldur sent (``META_KEY_MODELS``): every model is the
        offering's list as it is now, and a named list keeps only the names the
        offering still serves, or none.

        A key written before the stamp existed with an empty list -- every model, as
        the proxy reads it -- is read as stamped every model, so it is narrowed to the
        offering's list: a key minted before the offering named its ``models`` would
        otherwise call every model the proxy serves. One with a named list only loses
        the models the offering no longer serves; nothing is added to it, since what
        Waldur allows it is not known. An unrestricted offering (no ``models``) drops
        nothing from such a key.
        """
        listed = record.get("models")
        current = [str(model) for model in listed] if isinstance(listed, list) else []
        stamp = self._key_metadata(record).get(META_KEY_MODELS)
        if not isinstance(stamp, list) and listed == []:
            stamp = [ALL_MODELS]
        if isinstance(stamp, list):
            names = [str(model) for model in stamp]
            if names == [ALL_MODELS]:
                wanted = list(self.models)
            elif not names:
                wanted = [NO_MODELS]
            elif self.models:
                wanted = [name for name in names if name in self.models] or [NO_MODELS]
            else:
                wanted = names
        else:
            if not self.models or not current:
                # No ``models`` read off the key at all: nothing to narrow it from.
                return None
            wanted = [
                name for name in current if name == NO_MODELS or name in self.models
            ] or [NO_MODELS]
        if sorted(wanted) == sorted(current):
            return None
        return wanted

    def _mint(
        self,
        alias: str,
        *,
        blocked: bool,
        limits: dict | None = None,
        models: list | None = None,
        metadata: dict | None = None,
        spend: float | None = None,
    ) -> dict:
        """Mint one key with a model allowlist and the rate backstops applied.

        The resource's own limits win over the offering-wide defaults: a key minted
        without them would carry no ``max_budget`` at all until the resource's limits
        were next edited, which is exactly the burst the backstop exists to stop.
        ``models`` defaults to the offering's allowlist. ``spend`` is what a rotation
        carries over from the key it replaces (``_month_spend``).
        """
        fields = self._backstop_fields(limits or {})
        # Only a rotation carries spend over; a fresh key starts at the proxy's 0. A key
        # with no month budget has no reset either, so its spend would never go back.
        extra = {"spend": spend} if spend and fields["max_budget"] is not None else {}
        return self.litellm_client.generate_key(
            alias,
            models=self.models if models is None else models,
            blocked=blocked,
            max_budget=fields["max_budget"],
            budget_duration=fields["budget_duration"],
            budget_limits=fields["budget_limits"],
            tpm_limit=fields["tpm_limit"],
            rpm_limit=fields["rpm_limit"],
            metadata=metadata,
            **extra,
        )

    def rotate_resource_key(
        self,
        client_id: str,
        resource_backend_id: str,
        known_client_ids: list | None = None,
        limits: dict | None = None,
        allowed_models: list | None = None,
        resource_limits: dict | None = None,
        spending_limits: dict | None = None,
        resource_spending_limits: dict | None = None,
    ) -> str:
        """Replace one key's material, keeping its alias, and return the new plaintext.

        The resource's other keys are untouched, so rotation is zero-downtime. The
        alias is a stable slot, so only the secret is returned.

        ``/key/{key}/regenerate`` does this in place but is enterprise-gated, so on an
        open-source proxy the fallback is delete-then-mint under the same alias — the
        delete is what frees the alias, which LiteLLM requires to be globally unique.

        ``client_id`` has to be one of the resource's slots, and a slot the proxy lost
        is minted back only when it is one of ``known_client_ids``, the ids Waldur
        holds for the resource -- None, Waldur's list could not be read, refuses it.
        Waldur sets a key's client_id only from what this agent reported, so this is
        defence in depth: a rotation naming any other id would mint a key under it.
        A rotation of a key the proxy holds reuses its alias, so a lost reply leaves no
        key behind for Waldur to lose track of.

        Waldur rotates only a key it shows as serving and settles it OK, so a key
        still paused on its own here is the residue of a pause whose acknowledgement
        was lost: its pause is lifted.

        ``limits`` and ``allowed_models`` are the key's own settings in Waldur. When
        they are given they are applied to the rotated key whichever way it is
        rotated, as an update would: Waldur rotates a key that changes hands, and the
        same edit may change its limits and models. Without them (Waldur could not be
        read) the key keeps the model list and limits it has here, and a key the proxy
        lost is minted back failing closed.

        ``resource_limits``, Waldur's limits of the resource, win over the stamp on its
        keys as on a mint: a lost key that was the resource's only one has no sibling
        to read them from; ``resource_spending_limits`` are its windows, as on a mint.
        ``spending_limits`` are the key's own per period, as on a mint
        (``_key_own_limits``).
        """
        if not self._slot_pattern(resource_backend_id).fullmatch(client_id):
            msg = f"{client_id!r} is not a key slot of resource {resource_backend_id}"
            raise LiteLLMBackendError(msg)
        records = self._keys_with_named(resource_backend_id, client_id)
        record = records.get(client_id)
        if record is None:
            if known_client_ids is None or client_id not in known_client_ids:
                msg = (
                    f"LiteLLM key {client_id} is missing from the proxy and Waldur's "
                    "keys of the resource could not be read or do not include it; not "
                    "minting it back"
                )
                raise LiteLLMBackendError(msg)
            return self._mint_lost_key(
                client_id,
                resource_backend_id,
                records,
                limits,
                allowed_models,
                self._waldur_or_stamped_limits(
                    records, resource_limits, resource_spending_limits
                ),
                spending_limits,
            )

        token = self._require_token(client_id, record)
        has_settings = limits is not None or allowed_models is not None
        # Checked before anything changes: a refused list leaves the key as it was.
        models = self._key_models(allowed_models) if has_settings else None
        # Read before anything changes: after the delete below this key is gone from
        # the listing, and a resource whose only other key is blocked would otherwise
        # look unpaused and get a live replacement.
        blocked = self._resource_is_paused(resource_backend_id, records)
        self_paused = self._is_self_paused(record)
        key_limits: dict | None = None
        if has_settings:
            own_limits = self._key_own_limits(limits, spending_limits)
            key_resource_limits = self._waldur_or_stamped_limits(
                records, resource_limits, resource_spending_limits
            )
            # Read before the key's metadata, which is re-read to be written back whole.
            chat_spend = self._holder_chat_spend(resource_backend_id)
        # The delete-and-mint below carries this metadata over outside the lock; a
        # budget written meanwhile is recomputed by the next pass.
        with _KEY_METADATA_LOCK:
            metadata = {
                **self._current_metadata(token, record),
                META_KEY_PAUSED: False,
                META_RESOURCE_PAUSED: blocked,
            }
            if has_settings:
                fields, deduction = self._key_fields(
                    own_limits,
                    key_resource_limits,
                    self._chat_deduction(client_id, chat_spend, metadata),
                    self._carried_windows(metadata),
                )
                metadata[META_KEY_LIMITS] = own_limits
                metadata[META_RESOURCE_LIMITS] = key_resource_limits
                metadata[META_KEY_MODELS] = self._models_stamp(allowed_models)
                self._record_chat_deduction(metadata, deduction)
                # What a delete-and-mint below mints with: these fields, read back as
                # limits, so the new key keeps the budget net of its holder's chat.
                key_limits = self._limits_from_records({client_id: fields})
                # Written before the regenerate, which changes the hash this write needs,
                # and lifting the key's own pause as an update does.
                self.litellm_client.update_key(
                    token,
                    {
                        **self._key_update_fields(record, fields),
                        "models": models,
                        "blocked": blocked,
                        "metadata": metadata,
                    },
                )
            elif self_paused or record.get("blocked"):
                # Lifted before the regenerate, which changes the hash this write needs:
                # a stale pause of its own, or a block left by a failed rotation or put
                # on by hand -- the rotation replaces the secret it was meant to stop.
                self.litellm_client.update_key(token, {"blocked": blocked, "metadata": metadata})

        def follow_chat(key: dict | None) -> None:
            """The holder's chat follows the key, once its secret has changed.

            Not before: a handed-over key's chat would move to its new holder while
            the old secret, which the previous holder has, still served.
            """
            if has_settings:
                self._follow_key_chat(resource_backend_id, client_id, None if blocked else models)
            elif self_paused:
                # The core's restore ran while the key was still paused, so it skipped
                # the holder; their chat comes back with the key. A chat-side failure
                # must not fail the rotation: the next membership sync reopens it.
                try:
                    for email, holder in self._key_holders(resource_backend_id, client_id).items():
                        self._apply_key_chat(
                            email, None if blocked else key, full_name=holder.get("user_alias")
                        )
                except BackendError:
                    logger.exception("Unable to reopen the chat of key %s's holder", client_id)

        try:
            new_key = self.litellm_client.regenerate_key(token)
        except LiteLLMEnterpriseFeatureError:
            logger.info(
                "/key/regenerate is enterprise-only on this proxy; rotating %s by "
                "delete-and-mint",
                client_id,
            )
        except BackendError:
            self._block_after_failed_rotation(client_id, token, record)
            raise
        else:
            logger.info("Rotated LiteLLM key %s in place", client_id)
            # Without settings the key's models are the ones it had.
            follow_chat(record)
            return new_key

        if not has_settings:
            # Same reason the pause state is read above: after the delete the record
            # is gone, and with it the only in-hand copy of this key's backstop, model
            # list and metadata.
            key_limits = self._limits_from_records({client_id: record})
            kept = record.get("models")
            models = list(kept) if isinstance(kept, list) else None
        # The new key's spend and windows start at 0 on the proxy: without these, a
        # holder who spent the key's budget could rotate it and spend it again.
        key_limits = self._carry_window_spend(client_id, key_limits or {}, metadata)
        self.litellm_client.delete_keys([token])
        new_key = self._mint(
            client_id,
            blocked=blocked,
            limits=key_limits,
            models=models,
            metadata=metadata,
            spend=self._month_spend(record),
        )["key"]
        logger.info("Rotated LiteLLM key %s by delete-and-mint (blocked=%s)", client_id, blocked)
        if not blocked:
            self._hold_if_paused_since(resource_backend_id, client_id)
        follow_chat({"models": models} if isinstance(models, list) else record)
        return new_key

    def _block_after_failed_rotation(self, client_id: str, token: str, record: dict) -> None:
        """Block a key whose in-place regenerate failed, so its old secret stops serving.

        Waldur rotates a key that changes hands, and the old secret is what the previous
        holder has: left serving, it outlives the handover. The rotation errs in
        Waldur, and the next one -- or an update or resume -- writes the key serving
        again. Stamped not paused for its resource, so a resource restore leaves it.
        A failed block is logged; the rotation's own error is what is raised.
        """
        try:
            with _KEY_METADATA_LOCK:
                metadata = {
                    **self._current_metadata(token, record),
                    META_RESOURCE_PAUSED: False,
                }
                self.litellm_client.update_key(token, {"blocked": True, "metadata": metadata})
        except BackendError:
            logger.exception("Unable to block key %s after its rotation failed", client_id)
            return
        logger.warning(
            "Rotating LiteLLM key %s in place failed; blocked it so its old secret stops serving",
            client_id,
        )

    def _carry_window_spend(self, alias: str, limits: dict, metadata: dict) -> dict:
        """``limits`` with the slot's window spend so far taken off its day and week caps.

        The proxy counts a window per key hash and drops a ``spend`` sent with one, so a
        replacement minted with the full caps could spend each window again. ``limits``
        are already net of what an earlier rotation carried (``_carried_windows``), so
        only the spend since is taken off. The total is noted in ``metadata`` for later
        budget writes. Spend that cannot be read takes nothing off and keeps the note.
        """
        windows = {
            period: _SPEND_LIMITS[period]
            for period in BUDGET_WINDOWS
            if limits.get(_SPEND_LIMITS[period]) is not None
        }
        if not windows:
            metadata.pop(META_CARRIED_WINDOWS, None)
            return limits
        starts = self._chat_period_starts()
        spent = self._slot_window_spend(alias, starts)
        if spent is None:
            return limits
        already = self._carried_windows(metadata)
        carried: dict = {}
        limits = dict(limits)
        for period, name in windows.items():
            # Never below what was carried before: a read that lost a deleted key's rows
            # would otherwise hand that spend back at the next budget write.
            total = max(spent.get(period, 0.0), already.get(period, 0.0))
            since_last = max(0.0, total - already.get(period, 0.0))
            limits[name] = max(0.0, round(limits[name] - since_last, 6))
            if total:
                carried[period] = {"since": starts[period], "spend": total}
        if carried:
            metadata[META_CARRIED_WINDOWS] = carried
        else:
            metadata.pop(META_CARRIED_WINDOWS, None)
        return limits

    def _follow_key_chat(
        self, resource_backend_id: str, client_id: str, models: list | None
    ) -> None:
        """Bring the chat of the key's holders in line with its models, or close it.

        ``models`` None closes it. A chat-side failure must not fail the key command
        that called this: the next membership sync repairs it.
        """
        try:
            for email, holder in self._key_holders(resource_backend_id, client_id).items():
                self._apply_key_chat(
                    email,
                    None if models is None else {"models": models},
                    full_name=holder.get("user_alias"),
                )
        except BackendError:
            logger.exception("Unable to bring the chat of key %s's holder in line", client_id)

    def _mint_lost_key(
        self,
        client_id: str,
        resource_backend_id: str,
        records: dict,
        limits: dict | None,
        allowed_models: list | None,
        resource_limits: dict,
        spending_limits: dict | None = None,
    ) -> str:
        """Mint a slot the proxy lost back, as restricted as the key Waldur shows.

        The slot is gone (removed out-of-band, or a rotation that died between the
        delete and the mint), and its own settings went with it, so they come from
        Waldur: its models and own limits, with the resource's limits as on a mint.
        The resource's pause holds it like any other key.

        With no settings at all (Waldur could not be read) it fails closed: minted
        under a pause of its own with no models, so it serves nothing until an update
        or a resume from Waldur writes its settings and lifts the pause. Minting it
        with the offering's models instead would widen a restricted key, and its chat.
        """
        resource_paused = self._resource_is_paused(resource_backend_id, records)
        if limits is None and allowed_models is None:
            logger.warning(
                "Key %s is missing from the proxy and its settings in Waldur are not "
                "known; minting a replacement paused with no models until an update "
                "or a resume from Waldur applies them",
                client_id,
            )
            models = [NO_MODELS]
            blocked = True
            limits_to_apply = resource_limits
            metadata = {
                META_KEY_PAUSED: True,
                META_RESOURCE_LIMITS: resource_limits,
                META_RESOURCE_PAUSED: resource_paused,
            }
            self._stamp_owner(metadata, records)
        else:
            # Checked before anything is created: a refused list leaves nothing behind.
            models = self._key_models(allowed_models)
            own_limits = self._key_own_limits(limits, spending_limits)
            blocked = resource_paused
            # Net of the holder's chat, as on a rotation: the full budget would let the
            # new key spend what its holder already used in chat until the next pass.
            # Unreadable chat takes nothing off; the lost key's last deduction went
            # with it.
            fields, deduction = self._key_fields(
                own_limits,
                resource_limits,
                self._chat_deduction(
                    client_id, self._holder_chat_spend(resource_backend_id), {}
                ),
            )
            limits_to_apply = self._limits_from_records({client_id: fields})
            metadata = {
                META_KEY_LIMITS: own_limits,
                META_RESOURCE_LIMITS: resource_limits,
                META_KEY_MODELS: self._models_stamp(allowed_models),
                META_RESOURCE_PAUSED: blocked,
            }
            self._stamp_owner(metadata, records)
            self._record_chat_deduction(metadata, deduction)
            logger.warning("Key %s is missing from the proxy; minting a replacement", client_id)
        new_key = self._mint(
            client_id,
            blocked=blocked,
            limits=limits_to_apply,
            models=models,
            metadata=metadata,
        )["key"]
        if not blocked:
            self._hold_if_paused_since(resource_backend_id, client_id)
        # The holder's chat follows the new key, as after an update.
        self._follow_key_chat(resource_backend_id, client_id, None if blocked else models)
        return new_key

    @classmethod
    def _stamp_owner(
        cls, metadata: dict, records: dict, resource_uuid: str | None = None
    ) -> None:
        """Stamp the resource's UUID on a key about to be minted, when it is known.

        From the caller, or else from the resource's other keys. A key minted without
        it still carries the limit stamps, so it stays the resource's as a legacy key.
        """
        owner = resource_uuid or cls._sibling_owner(records)
        if owner:
            metadata[META_KEY_RESOURCE] = owner

    def prune_unknown_resource_keys(self, resource_backend_id: str, keep: list) -> None:
        """Drop the resource's keys that Waldur does not hold.

        Runs at provisioning, before anything is minted, so the only keys in scope are
        the residue of an interrupted earlier create: live at the proxy with no row in
        Waldur, which means nothing could ever rotate or revoke them. Only keys the
        plugin minted for this resource are in scope (``_resource_keys``); a key someone
        else made in the same slot pattern is never deleted here.

        The core only calls this with a set it could actually read — ``None`` there
        means unknown and nothing is pruned — so an empty ``keep`` here is a genuine
        "Waldur holds none of these", not a failed lookup.
        """
        keep_set = set(keep)
        doomed = [
            token
            for alias, record in self._resource_keys(
                resource_backend_id, self._provisioning_uuid(resource_backend_id)
            ).items()
            if alias not in keep_set and (token := self._token(record))
        ]
        if not doomed:
            return
        logger.info(
            "Pruning %d LiteLLM key(s) of resource %s that Waldur does not hold",
            len(doomed),
            resource_backend_id,
        )
        self.litellm_client.delete_keys(doomed)

    # --- per-key lifecycle ------------------------------------------------------

    def mint_resource_key(
        self,
        resource_backend_id: str,
        reserved_client_ids: list,
        limits: dict | None = None,
        allowed_models: list | None = None,
        resource_limits: dict | None = None,
        spending_limits: dict | None = None,
        resource_spending_limits: dict | None = None,
        resource_uuid: str | None = None,
    ) -> dict:
        """Add one key to the resource, as its next free ``<backend_id>-<n>`` slot.

        A slot Waldur still holds -- a deleted key's included -- is skipped even though
        the proxy no longer has it, because usage is attributed by alias. Like
        ``generate_resource_keys``, the key lands blocked on a paused resource.

        ``resource_limits``, Waldur's limits of the resource, win over the ones the
        last reconciliation stamped on its keys: Waldur is the authority, and the
        stamp lags a limit change by up to a membership-sync period. They are also the
        only source for a resource's first key, which has no siblings to read them
        from. ``resource_spending_limits`` are the resource's day/week/month windows
        from the same read, so a first key is held to them from its mint rather than
        from the next membership sync. Without them (an older core) the stamp is used
        as before.

        ``resource_uuid`` is stamped on the key as its owner (``META_KEY_RESOURCE``);
        from an older core, the UUID its sibling keys carry is used instead.
        """
        # Checked before anything is created: a refused list leaves nothing behind.
        models = self._key_models(allowed_models)
        resource_uuid = self._uuid_hex(resource_uuid)
        taken = self._slot_keys(resource_backend_id)
        records = {
            alias: record for alias, record in taken.items() if self._owns(record, resource_uuid)
        }
        blocked = self._resource_is_paused(resource_backend_id, records)
        own_limits = self._key_own_limits(limits, spending_limits)
        resource_limits = self._waldur_or_stamped_limits(
            records, resource_limits, resource_spending_limits
        )
        # Every alias in the pattern is skipped, the resource's or not: the proxy
        # refuses a duplicate alias outright.
        alias = next(
            self._free_aliases(resource_backend_id, set(taken) | set(reserved_client_ids))
        )
        metadata = {
            META_KEY_LIMITS: own_limits,
            META_RESOURCE_LIMITS: resource_limits,
            META_KEY_MODELS: self._models_stamp(allowed_models),
        }
        self._stamp_owner(metadata, records, resource_uuid)
        response = self._mint(
            alias,
            blocked=blocked,
            limits=self._tighter_limits(own_limits, resource_limits),
            models=models,
            metadata={**metadata, META_RESOURCE_PAUSED: blocked},
        )
        logger.info("Minted LiteLLM key %s (blocked=%s)", alias, blocked)
        if not blocked:
            self._hold_if_paused_since(resource_backend_id, alias)
        return {"client_id": alias, "api_key": response["key"]}

    def pause_resource_key(self, client_id: str, resource_backend_id: str) -> None:
        """Block one key under its own pause; its siblings keep serving.

        The pause is recorded on the key, so a resource restore leaves it blocked. A
        key the proxy no longer holds cannot serve, so it counts as paused.
        """
        record = self._keys_with_named(resource_backend_id, client_id).get(client_id)
        if record is None:
            logger.warning(
                "LiteLLM key %s is missing from the proxy; it cannot serve, so it counts "
                "as paused",
                client_id,
            )
            for email in self._key_holders(resource_backend_id, client_id):
                self._apply_key_chat(email, None)
            return
        token = self._require_token(client_id, record)
        with _KEY_METADATA_LOCK:
            metadata = {**self._current_metadata(token, record), META_KEY_PAUSED: True}
            # One write for both, so the key is never blocked without the record that
            # keeps a resource restore from unblocking it, nor recorded paused while
            # serving.
            self.litellm_client.update_key(token, {"blocked": True, "metadata": metadata})
        logger.info("Paused LiteLLM key %s", client_id)
        # A key paused at its limit has to stop its holder's chat too, or the limit
        # holds for API calls only.
        for email in self._key_holders(resource_backend_id, client_id):
            self._apply_key_chat(email, None)

    def resume_resource_key(
        self,
        client_id: str,
        resource_backend_id: str,
        limits: dict | None = None,
        allowed_models: list | None = None,
        spending_limits: dict | None = None,
    ) -> None:
        """Lift a key's own pause and apply its settings; a paused resource still holds it."""
        self._configure_key(
            client_id, resource_backend_id, limits, allowed_models, spending_limits
        )
        logger.info("Resumed LiteLLM key %s", client_id)

    def update_resource_key(
        self,
        client_id: str,
        resource_backend_id: str,
        limits: dict | None = None,
        allowed_models: list | None = None,
        spending_limits: dict | None = None,
    ) -> None:
        """Apply a key's own limits and model list."""
        self._configure_key(
            client_id, resource_backend_id, limits, allowed_models, spending_limits
        )
        logger.info("Updated LiteLLM key %s", client_id)

    def _configure_key(
        self,
        client_id: str,
        resource_backend_id: str,
        limits: dict | None,
        allowed_models: list | None,
        spending_limits: dict | None = None,
    ) -> None:
        """Write a key's own settings and lift its own pause, in one ``/key/update``.

        Resume and update both settle the key OK in Waldur, so either way it must serve
        afterwards, unless its resource is paused, which holds it with its siblings.
        An update lifts a stale pause too: one left by a pause whose acknowledgement
        never reached Waldur. Every field is written whole, so a replay changes nothing.
        """
        models = self._key_models(allowed_models)
        records = self._keys_with_named(resource_backend_id, client_id)
        record = records.get(client_id)
        if record is None:
            msg = (
                f"LiteLLM key {client_id} is missing from the proxy; rotate it to mint "
                "a replacement"
            )
            raise LiteLLMBackendError(msg)
        token = self._require_token(client_id, record)
        own_limits = self._key_own_limits(limits, spending_limits)
        resource_limits = self._resource_limits_from_records(records)
        # Read before the key's metadata, which is re-read to be written back whole.
        chat_spend = self._holder_chat_spend(resource_backend_id)
        blocked = self._resource_is_paused(resource_backend_id, records)
        with _KEY_METADATA_LOCK:
            current = self._current_metadata(token, record)
            fields, deduction = self._key_fields(
                own_limits,
                resource_limits,
                self._chat_deduction(client_id, chat_spend, current),
                self._carried_windows(current),
            )
            metadata = {
                **current,
                META_KEY_PAUSED: False,
                META_RESOURCE_PAUSED: blocked,
                META_KEY_LIMITS: own_limits,
                META_RESOURCE_LIMITS: resource_limits,
                META_KEY_MODELS: self._models_stamp(allowed_models),
            }
            self._record_chat_deduction(metadata, deduction)
            self.litellm_client.update_key(
                token,
                {
                    **self._key_update_fields(record, fields),
                    "models": models,
                    "blocked": blocked,
                    "metadata": metadata,
                },
            )
        # The holder's chat follows: reopened unless the resource holds the key, and
        # narrowed or widened to the key's models.
        for email, holder in self._key_holders(resource_backend_id, client_id).items():
            self._apply_key_chat(
                email,
                None if blocked else {"models": models},
                full_name=holder.get("user_alias"),
            )

    def delete_resource_key(self, client_id: str, resource_backend_id: str) -> None:
        """Revoke one key for good. A key the proxy no longer holds is already revoked.

        Its holder's chat closes with it, and their record stops pointing at it, so a
        resource restore does not reopen chat on a key that is gone.
        """
        record = self._keys_with_named(resource_backend_id, client_id).get(client_id)
        if record is None:
            logger.info("LiteLLM key %s is already gone from the proxy", client_id)
        else:
            self.litellm_client.delete_keys([self._require_token(client_id, record)])
            logger.info("Deleted LiteLLM key %s", client_id)
        holders = self._key_holders(resource_backend_id, client_id)
        for email in holders:
            self._apply_key_chat(email, None)
            # Read fresh: the listing may predate a write from another agent process
            # (the chat account recorded on the record), and the update replaces it all.
            current = self.litellm_client.get_user(email)
            fresh = self._user_metadata(current) if current else {}
            if fresh.get(META_KEY) != client_id:
                # Gone, or moved to another key since the listing: not this key's holder.
                continue
            self.litellm_client.update_user(email, {"metadata": {**fresh, META_KEY: ""}})
        if holders:
            self._invalidate_users_cache()

    def delete_resource(self, waldur_resource: WaldurResource, **kwargs: object) -> None:
        """Remove every one of the resource's keys from the proxy.

        Mirrors :meth:`pause_resource` on the key that cannot be addressed: without the
        hash there is no way to delete it, and it keeps serving after the resource is
        gone from Waldur — an orphan nothing can ever rotate or revoke. Every other key
        is still deleted (one bad record must not strand the rest), and the failure is
        then raised so the terminate order errs instead of reporting a clean removal.
        """
        del kwargs
        backend_id = waldur_resource.backend_id
        if not backend_id:
            logger.warning("No backend_id for resource %s; nothing to delete", waldur_resource.uuid)
            return
        resource_uuid = self._uuid_hex(self._client_id(waldur_resource))
        if self.waldur_rest_client is not None:
            # Keys an older agent minted are the resource's too, and a terminate is
            # the last call that can revoke them: Waldur lists the resource no more.
            owned = self._claim_waldur_keys(
                waldur_resource, self.waldur_rest_client, strict=True
            )
        else:
            owned = self._resource_keys(backend_id, resource_uuid)
        # Members first, keys second. A member left behind after the keys are gone is
        # the dangerous residue: they can still chat (that traffic never touched this
        # resource's keys) and their spend accrues against a resource Waldur has
        # terminated. A key left behind while the members are gone only fails closed.
        self._remove_all_users(backend_id)

        tokens = []
        orphans = []
        for alias, record in owned.items():
            token = self._token(record)
            if token:
                tokens.append(token)
            else:
                logger.error(
                    "LiteLLM returned no token handle for key %s; it cannot be deleted "
                    "and will keep serving after resource %s is gone",
                    alias,
                    waldur_resource.uuid,
                )
                orphans.append(alias)
        self.litellm_client.delete_keys(tokens)
        logger.info(
            "Deleted %d LiteLLM key(s) for resource %s", len(tokens), waldur_resource.uuid
        )
        if orphans:
            msg = (
                f"LiteLLM key(s) {', '.join(orphans)} of resource {backend_id} have no "
                "token handle and could not be deleted"
            )
            raise LiteLLMBackendError(msg)

    def _remove_all_users(self, resource_backend_id: str) -> None:
        """Revoke every member of a resource that is going away.

        Failures are logged and do not stop the deletion: the keys still have to go,
        and a terminate that aborts halfway leaves a live resource in Waldur's past.
        """
        try:
            owned = self._resource_user_map(resource_backend_id)
        except BackendError:
            # The keys still have to go. Raising here would abort ``delete_resource``
            # before the key-deletion loop, so a listing failure would leave every key
            # of a terminated resource serving.
            logger.exception(
                "Unable to list the users of resource %s; continuing with key deletion",
                resource_backend_id,
            )
            return
        if not owned:
            return
        for email in sorted(owned.values()):
            try:
                self._revoke_chat_access(email, permanent=True)
            except BackendError:
                logger.exception("Unable to revoke chat access for %s", email)
        released = 0
        for email in sorted(owned.values()):
            try:
                self._release_litellm_user(email, resource_backend_id)
            except BackendError:
                logger.exception(
                    "Unable to release LiteLLM user %s from resource %s",
                    email,
                    resource_backend_id,
                )
            else:
                released += 1
        logger.info("Removed %d user(s) from resource %s", released, resource_backend_id)
        self._invalidate_users_cache()

    # --- state transitions ------------------------------------------------------

    def pause_resource(
        self, resource_backend_id: str, resource_uuid: str | None = None
    ) -> bool:
        """Block every key of the resource.

        Reports success only when nothing is left serving. The return value is the
        processor's only success signal (it logs "Pausing is successfully completed"
        on True and nothing retries within the cycle), so reporting True while one key
        of the pair still answers would announce an enforced quota that is not
        enforced. Every key is still attempted — one failure must not strand the rest.

        A key the proxy no longer holds is not a failure: it cannot serve traffic, so
        the resource is paused as far as this is concerned.

        A key already paused on its own keeps its own pause recorded, so the
        resource's restore does not lift it. A serving key is
        blocked and stamped blocked for its resource (``META_RESOURCE_PAUSED``), which is
        what the restore goes by; a key already blocked is left alone
        (``_block_for_resource``).

        ``resource_uuid`` (from a core that sends it, ``takes_resource_uuid``) narrows
        the keys to the ones stamped for this resource: two offerings on one proxy can
        each hand out the same slug backend id, and Waldur's uniqueness check sees one
        offering only.
        """
        self._paused_resources.add(resource_backend_id)
        records = self._resource_keys(resource_backend_id, self._uuid_hex(resource_uuid))
        if not records:
            logger.warning(
                "Resource %s owns no keys on the LiteLLM proxy; nothing to pause",
                resource_backend_id,
            )
            return False

        # Both surfaces, because blocking the keys only closes the API one. Chat runs
        # on Open WebUI's shared key, which no per-resource block can reach.
        paused = self._set_chat_access_for_resource(resource_backend_id, enabled=False)
        for alias, record in records.items():
            token = self._token(record)
            if not token:
                # Without the hash there is no way to address the key, and it is still
                # serving — the same outcome as a failed block.
                logger.error("LiteLLM returned no token handle for key %s; cannot pause it", alias)
                paused = False
                continue
            try:
                if not self._block_for_resource(token, records):
                    logger.info("Key %s is already gone from the proxy", alias)
            except LiteLLMBackendError:
                # A swallowed pause silently defeats quota enforcement — the over-limit
                # key keeps serving — so this is an error, not a quiet warning.
                logger.exception("Unable to pause (block) key %s", alias)
                paused = False
        return paused

    def restore_resource(
        self, resource_backend_id: str, resource_uuid: str | None = None
    ) -> bool:
        """Unblock every key of the resource.

        The mirror of :meth:`pause_resource`, and asymmetric with it on purpose: a
        pause asks "is anything still serving?", a restore asks "is everything serving
        again?". So a key the proxy has lost fails a restore while it satisfies a
        pause — the resource comes back with fewer working keys than Waldur holds, and
        only a portal-driven rotation can replace one.

        A key paused on its own stays blocked: the resource coming back does not bring
        it back. It counts as restored, since it is in the state Waldur shows. So does a
        key blocked other than for the resource's pause (``_blocked_for_resource``) --
        by an operator on the proxy, say: this runs every membership sync, and
        unblocking it would undo the operator's block within the hour.

        Only a key read as blocked is unblocked, and it is read again just before: this
        runs every membership-sync cycle, and a per-key pause landing between the listing
        and the unblock would otherwise be undone -- after Waldur had already been told
        the key is paused, so nothing would ever pause it again.

        A key written before ``META_RESOURCE_PAUSED`` existed gets it here, metadata
        only: ``True`` on an older agent's paused keys before any is lifted, ``False`` on
        a key blocked by hand beside serving siblings and on each serving key.

        Where key budgets have their holders' chat taken off, they are recomputed here
        too (``_write_key_budgets``), from the limits stamped on each key.
        """
        self._paused_resources.discard(resource_backend_id)
        records = self._resource_keys(resource_backend_id, self._uuid_hex(resource_uuid))
        if not records:
            logger.warning(
                "Resource %s owns no keys on the LiteLLM proxy; nothing to restore",
                resource_backend_id,
            )
            return False

        restored = self._set_chat_access_for_resource(
            resource_backend_id, enabled=True, key_records=records
        )
        # An older agent's pause is recorded on all its keys before any is lifted: the
        # listing shows them all blocked together only now. Lifted one by one, a key
        # whose unblock failed would read as blocked by hand beside its lifted siblings
        # at the next restore, and stay blocked for good.
        for alias, record in records.items():
            if (
                record.get("blocked")
                and self._resource_pause_stamp(record) is None
                and not self._is_self_paused(record)
                and self._blocked_for_resource(record, records)
            ):
                self._stamp_serving(alias, record, stamp=True)
        for alias, record in records.items():
            if self._is_self_paused(record) and not record.get("blocked"):
                # Paused on its own but serving: a pause that landed between an earlier
                # restore's re-read and its unblock. Nothing else would ever block it.
                # Read again first, as before an unblock: a resume landing since the
                # listing lifted that pause, and blocking now would undo it.
                token = self._token(record)
                if token:
                    try:
                        current = self.litellm_client.get_key(token)
                        if (
                            isinstance(current, dict)
                            and self._is_self_paused(current)
                            and not current.get("blocked")
                        ):
                            self.litellm_client.block(token)
                    except LiteLLMBackendError as exc:
                        logger.warning("Unable to re-block paused key %s: %s", alias, exc)
                continue
            if not record.get("blocked") and self._resource_pause_stamp(record) is None:
                self._stamp_serving(alias, record)
                continue
            if self._is_self_paused(record) or not record.get("blocked"):
                continue
            if not self._blocked_for_resource(record, records):
                logger.info(
                    "Key %s was not blocked for its resource's pause; leaving it blocked",
                    alias,
                )
                if self._resource_pause_stamp(record) is None:
                    # Kept, so a later restore -- once its serving siblings are paused
                    # on their own or deleted -- does not read it as an older pause.
                    self._stamp_serving(alias, record)
                continue
            token = self._token(record)
            if not token:
                logger.warning("LiteLLM returned no token handle for key %s", alias)
                restored = False
                continue
            try:
                if not self._lift_resource_block(token, alias, records):
                    logger.warning("Key %s is gone from the proxy and cannot be restored", alias)
                    restored = False
            except LiteLLMBackendError as exc:
                logger.warning("Unable to restore (unblock) key %s: %s", alias, exc)
                restored = False
        if self.usage_client is not None:
            # Event-based membership sync runs no periodic limits pass, but this runs on
            # every serving resource from the hourly status pass (and every polling
            # cycle): it keeps the chat taken off each key's budget current, and puts it
            # back once the month turns.
            self._write_key_budgets(resource_backend_id, records, None)
        return restored

    def downscale_resource(
        self, resource_backend_id: str, resource_uuid: str | None = None
    ) -> bool:
        """A key has no partial-capacity state; block it as the safe interpretation."""
        return self.pause_resource(resource_backend_id, resource_uuid)

    # --- limits -----------------------------------------------------------------

    def _collect_resource_limits(
        self, waldur_resource: WaldurResource
    ) -> tuple:
        # Limits are held and enforced by Waldur; nothing to read back from the proxy.
        del waldur_resource
        return {}, {}

    def set_resource_limits(
        self, resource_backend_id: str, limits: dict, resource_uuid: str | None = None
    ) -> None:
        """Mirror the resource's limits onto its keys as a metering backstop.

        Waldur stays the enforcement authority (report -> pause -> block); this only
        keeps a burst between two reporting cycles from outrunning the metering. Each
        key carries the resource's full budget rather than a share of it: the keys are
        alternatives for one consumer, not separate allowances, and splitting the
        budget would throttle a consumer using a single key to half its entitlement.

        Unlike the base implementation, ``unit_factor`` is deliberately not applied.
        The reporting side does not apply it either -- usage rows come back in the
        proxy's own units -- so both directions speak Waldur units and a limit can
        never end up measured differently from the usage it is compared against.
        Honouring it here alone would produce exactly that mismatch. Nor is a
        component's ``decimal_places`` applied: ``max_budget`` is a float on the
        proxy, so a fractional budget is written as Waldur holds it.

        A key with limits of its own gets the tighter of its own and the resource's,
        field by field, and the resource's limits are stamped on every key so a key
        minted before the next cycle can start from them. Where chat follows the key,
        its holder's chat this month is taken off its budget (``_key_fields``); this
        pass is what keeps that current as they chat and as the key changes hands.

        ``limits`` are the limit-based components, which is all an order carries; the
        resource's spending limits stay as last reconciled (``sync_resource_limits``).

        Each key's model list is brought in line with the offering's ``models`` in the
        same write (``_reconciled_models``): a model dropped from the offering stops
        being callable on the keys that had it, without an update from Waldur.

        ``resource_uuid`` (from a core that sends it, ``takes_resource_uuid``) narrows
        the keys to the ones stamped for this resource: two offerings on one proxy can
        each hand out the same slug backend id, and Waldur's uniqueness check sees one
        offering only.
        """
        records = self._resource_keys(resource_backend_id, self._uuid_hex(resource_uuid))
        self._write_key_budgets(
            resource_backend_id, records, self._resource_budget_limits(records, limits, None)
        )

    def _write_key_budgets(
        self, resource_backend_id: str, records: dict, resource_limits: dict | None
    ) -> None:
        """Write each key's backstop fields, net of its holder's chat, where they changed.

        ``resource_limits`` ``None`` takes each key's stamped resource limits: the status
        pass refreshes the chat taken off without Waldur's limits at hand.
        """
        chat_spend = self._holder_chat_spend(resource_backend_id) if records else {}
        for alias, record in records.items():
            token = self._token(record)
            if not token:
                continue
            metadata = self._key_metadata(record)
            if resource_limits is None and META_RESOURCE_LIMITS not in metadata:
                # Never reconciled: its budget is the next limits sync's to write.
                continue
            own_limits = metadata.get(META_KEY_LIMITS) or {}
            key_resource_limits = (
                (metadata.get(META_RESOURCE_LIMITS) or {})
                if resource_limits is None
                else resource_limits
            )
            fields, deduction = self._key_fields(
                own_limits,
                key_resource_limits,
                self._chat_deduction(alias, chat_spend, metadata),
                self._carried_windows(metadata),
            )
            if (
                (metadata.get(META_RESOURCE_LIMITS) or {}) == key_resource_limits
                and self._recorded_chat(metadata) == deduction
                and self._fields_match(record, fields)
                and self._reconciled_models(record) is None
            ):
                # Reconciliation runs every membership-sync cycle; writing values the
                # key already carries would be one /key/update per key per cycle.
                continue
            try:
                with _KEY_METADATA_LOCK:
                    current = self.litellm_client.get_key(token)
                    if not isinstance(current, dict):
                        current = record
                    metadata = self._key_metadata(current)
                    own_limits = metadata.get(META_KEY_LIMITS) or {}
                    if resource_limits is None:
                        key_resource_limits = metadata.get(META_RESOURCE_LIMITS) or {}
                    fields, deduction = self._key_fields(
                        own_limits,
                        key_resource_limits,
                        self._chat_deduction(alias, chat_spend, metadata),
                        self._carried_windows(metadata),
                    )
                    metadata[META_RESOURCE_LIMITS] = key_resource_limits
                    self._record_chat_deduction(metadata, deduction)
                    body = {**self._key_update_fields(current, fields), "metadata": metadata}
                    models = self._reconciled_models(current)
                    if models is not None:
                        logger.info("Bringing the models of key %s in line: %s", alias, models)
                        body["models"] = models
                    self.litellm_client.update_key(token, body)
                    self._keep_concurrent_pause(
                        alias, token, metadata, bool(current.get("blocked"))
                    )
            except LiteLLMBackendError as exc:
                # The backstop failing is not the same as enforcement failing: Waldur
                # still pauses on the reported usage, so this does not fail the order.
                logger.warning("Unable to apply limits to key %s: %s", alias, exc)

    def _keep_concurrent_pause(
        self, alias: str, token: str, written: dict, blocked_before: bool
    ) -> None:
        """Put back a key's own pause that a metadata write may have dropped.

        ``/key/update`` replaces ``metadata`` and the proxy has no compare-and-set, so
        a per-key pause (another process: the event loop) landing between this write's
        read and the write itself is overwritten, and the next resource restore would
        unblock a key Waldur shows paused. The key is read once more:

        - recorded paused, though this write said not: the pause landed after the
          write, so the flag stands but the pause wrote back a stale stamp -- the
          stamp is merged onto what is there now;
        - blocked since the read, but not recorded paused: something blocked it inside
          the window, and if it was a per-key pause its flag is what was dropped. It
          cannot be told from a resource pause, so it is recorded as the key's own --
          failing closed: a key that should serve stays blocked until Waldur resumes
          or updates it, rather than a paused key serving again.

        It narrows the window rather than closing it; a pause landing between this
        read and a later write still needs the next pass.
        """
        current = self.litellm_client.get_key(token)
        if not isinstance(current, dict):
            return
        metadata = self._key_metadata(current)
        paused_now = bool(metadata.get(META_KEY_PAUSED))
        if paused_now and not written.get(META_KEY_PAUSED):
            if metadata.get(META_RESOURCE_LIMITS) == written.get(META_RESOURCE_LIMITS):
                return
            metadata[META_RESOURCE_LIMITS] = written.get(META_RESOURCE_LIMITS)
        elif current.get("blocked") and not blocked_before and not paused_now:
            logger.warning(
                "Key %s was blocked while its limits were written; keeping it paused on "
                "its own in case the write dropped a key pause",
                alias,
            )
            metadata[META_KEY_PAUSED] = True
        else:
            return
        self.litellm_client.update_key(token, {"metadata": metadata})

    def sync_resource_limits(
        self, waldur_resource: WaldurResource, waldur_rest_client: AuthenticatedClient
    ) -> None:
        """Push Waldur's limits onto the resource's keys.

        The base implementation reconciles the other way — it pulls the backend's
        limits into Waldur — which is meaningless here: the proxy holds no limits of
        its own, so every cycle would read an empty set and log "No limits found in
        the backend".

        Waldur is the authority, so the reconciliation runs from Waldur outwards. It
        is what keeps a key minted before a limit change, or one re-minted by a
        rotation, carrying the resource's current backstop.
        """
        backend_id = waldur_resource.backend_id
        if not backend_id:
            return
        # An empty limit set is reconciled too, rather than skipped: it is how a
        # resource whose limits were cleared gets its keys back to the offering
        # defaults. Skipping it would leave the removed caps in place indefinitely.
        limits = waldur_resource.limits.to_dict() if waldur_resource.limits else {}
        records = self._claim_waldur_keys(waldur_resource, waldur_rest_client)
        self._write_key_budgets(
            backend_id,
            records,
            self._resource_budget_limits(
                records, limits, resource_spending_limits(waldur_resource)
            ),
        )

    def _claim_waldur_keys(
        self,
        waldur_resource: WaldurResource,
        waldur_rest_client: AuthenticatedClient,
        *,
        strict: bool = False,
    ) -> dict:
        """Stamp the resource's UUID on its unstamped keys, then return the keys it owns.

        Keys minted before the ownership stamp carry no UUID, and those of an agent
        older than the limit stamps carry no metadata at all -- the same as a key an
        operator made by hand. Waldur is what tells them apart: an unstamped key in the
        slot pattern whose alias Waldur holds for this resource is the resource's, and
        gets the stamp. Waldur is asked only while such a key exists, so a migrated
        proxy costs no extra call; a listing failure stamps nothing and is retried on
        the next pass. ``strict`` raises it instead when a key with no plugin metadata
        at all is left unclaimed: a terminate must not complete past keys it could not
        tell apart, since nothing revokes them afterwards.
        """
        backend_id = str(waldur_resource.backend_id)
        resource_uuid = str(self._uuid_hex(self._client_id(waldur_resource)))
        slot = self._slot_keys(backend_id)
        unstamped = [alias for alias, record in slot.items() if self._key_owner(record) is None]
        if unstamped:
            try:
                held = {
                    str(key.client_id)
                    for key in marketplace_resource_api_keys_list.sync_all(
                        client=waldur_rest_client,
                        resource_uuid=resource_uuid,  # ty: ignore[invalid-argument-type]
                    )
                    if key.client_id and key.state != ResourceApiKeyState.DELETED
                }
            except Exception as exc:
                bare = [alias for alias in unstamped if not self._owns(slot[alias], None)]
                if strict and bare:
                    msg = (
                        f"Unable to list the API keys of resource {resource_uuid} to tell "
                        f"whether {len(bare)} unstamped key(s) are its own"
                    )
                    raise LiteLLMBackendError(msg) from exc
                logger.exception(
                    "Unable to list the API keys of resource %s; its unstamped keys stay "
                    "unstamped until the next pass",
                    resource_uuid,
                )
                held = set()
            claimed = set(unstamped) & held
            for alias in sorted(claimed):
                slot[alias] = self._stamp_key_owner(alias, slot[alias], resource_uuid)
        else:
            claimed = set()
        # A key Waldur holds is the resource's whether or not its stamp was written: a
        # failed write must not leave it out of this pass, least of all a terminate's.
        return {
            alias: record
            for alias, record in slot.items()
            if alias in claimed or self._owns(record, resource_uuid)
        }

    def _stamp_key_owner(self, alias: str, record: dict, resource_uuid: str) -> dict:
        """Write the ownership stamp onto an existing key; return the record as stamped."""
        token = self._token(record)
        if not token:
            return record
        try:
            with _KEY_METADATA_LOCK:
                metadata = self._current_metadata(token, record)
                metadata[META_KEY_RESOURCE] = resource_uuid
                self.litellm_client.update_key(token, {"metadata": metadata})
        except BackendError:
            logger.exception("Unable to stamp key %s with its resource %s", alias, resource_uuid)
            return record
        logger.info("Stamped LiteLLM key %s with its resource %s", alias, resource_uuid)
        return {**record, "metadata": metadata}

    def get_resource_metadata(self, resource_backend_id: str) -> dict:
        """Report whether any of the resource's keys is currently serving."""
        records = self._resource_keys(resource_backend_id)
        return {
            "backend_type": self.backend_type,
            "active": any(not record.get("blocked") for record in records.values()),
        }

    # --- users and chat access --------------------------------------------------
    #
    # A LiteLLM *user* is not a credential and does not gate anything. It exists so
    # that chat traffic can be billed: Open WebUI authenticates every upstream call
    # with one shared virtual key and forwards the signed-in person's address, which
    # the proxy stamps onto the request's ``user_id`` -- after authentication, without
    # looking the address up. Two consequences shape everything below.
    #
    # First, the user record is an *attribution* record. Budgets, rate limits and model
    # allowlists written onto it are not consulted for chat traffic, because that
    # request authenticated as the shared key and was checked against the shared key's
    # owner. So this plugin writes nothing onto the user but identity and ownership.
    # A ``max_budget`` here would read as an enforced cap that enforces nothing at all.
    # Enforcement stays where it already is -- Waldur meters, pauses, and the
    # agent blocks the keys and demotes the chat account.
    #
    # Second, removing the LiteLLM user does not end chat access. An address the proxy
    # has never seen is not rejected; it accrues daily spend rows against a user row
    # that does not exist. Revocation therefore has to happen in Open WebUI, which is
    # why every removal path here touches both systems.
    #
    # Third, the record outlives the membership. The reporting backend recomputes the
    # month on every pass and attributes each day's chat usage through the ownership
    # recorded here, so removing a member *releases* the record -- closes their period
    # on it -- rather than deleting it. Deleting took the month's usage they already
    # had off the resource's bill. The record goes once its last period is older than
    # any month the agent still reports (``_prune_expired_users``).

    @staticmethod
    def _email_of(record: dict) -> str:
        """The address a managed user is keyed by, normalized for comparison."""
        return chat_accounts.canonical_email(str(record.get("user_id") or ""))

    @staticmethod
    def _user_metadata(record: dict) -> dict:
        metadata = record.get("metadata")
        return metadata if isinstance(metadata, dict) else {}

    def _managed_users(self) -> dict:
        """Return ``{email: record}`` for every member-role user on the proxy.

        The whole listing rather than one resource's slice, because ``/user/list``
        cannot filter on metadata and ownership only lives there. It is cached for part
        of a pass so the per-resource walk does not repeat it.
        """
        now = time.monotonic()
        cached = self._users_cache
        if cached is not None and now - cached[0] < _USER_CACHE_TTL:
            return cached[1]
        users = {}
        for record in self.litellm_client.list_users():
            email = self._email_of(record)
            if email:
                users[email] = record
        self._prune_expired_users(users)
        self._demote_legacy_members(users)
        self._users_cache = (now, users)
        return users

    @staticmethod
    def _stamped_by_waldur(metadata: dict) -> bool:
        """Whether the plugin has ever written ownership onto this record.

        Released records count too: a removed member keeps their record, and their
        sign-in, for the retention window.
        """
        return isinstance(metadata.get(META_OWNERSHIP), list) or bool(metadata.get(META_RESOURCE))

    def _demote_legacy_members(self, users: dict) -> None:
        """Switch members created as ``internal_user`` to the viewer role.

        Members used to be created as ``internal_user``, a role that can mint its own
        uncapped keys from the LiteLLM UI (see ``MEMBER_ROLE``). Runs on every fresh
        listing, whichever command asked for it, so each record is written once and
        then lists as a viewer. Only records the plugin stamped are touched: an
        ``internal_user`` an admin made by hand, and any admin role, are the operator's
        to decide. A failed write is logged and retried on the next listing.

        The write carries ``user_role`` alone, so it cannot clobber metadata another
        write changed since the listing was read.
        """
        for email, record in sorted(users.items()):
            if record.get("user_role") != LEGACY_MEMBER_ROLE:
                continue
            if not self._stamped_by_waldur(self._user_metadata(record)):
                continue
            try:
                self.litellm_client.update_user(email, {"user_role": MEMBER_ROLE})
            except BackendError:
                logger.exception(
                    "Unable to switch LiteLLM user %s from %s to %s; retrying on the "
                    "next pass",
                    email,
                    LEGACY_MEMBER_ROLE,
                    MEMBER_ROLE,
                )
                continue
            record["user_role"] = MEMBER_ROLE
            logger.info(
                "Switched LiteLLM user %s from %s to %s, which cannot mint keys",
                email,
                LEGACY_MEMBER_ROLE,
                MEMBER_ROLE,
            )
            self._warn_about_self_minted_keys(email)

    def _warn_about_self_minted_keys(self, email: str) -> None:
        """Log every key a just-demoted member owns, for the operator to revoke.

        The role switch stops new keys, not old ones: LiteLLM lets every non-admin role
        call the model routes, so a key the member minted while they were an
        ``internal_user`` keeps working -- uncapped, on every model, and unbilled.
        The plugin's own keys carry no ``user_id``, so anything listed here is one it
        did not mint. They are reported rather than deleted: they were never Waldur's,
        and revoking someone's credential is the operator's call. Runs on every switch,
        so a key minted after SSO handed the role back is caught by the next one.
        """
        try:
            keys = self.litellm_client.list_user_keys(email)
        except BackendError:
            logger.exception("Unable to list the LiteLLM keys owned by %s", email)
            return
        for key in keys:
            logger.warning(
                "LiteLLM user %s owns key %s (alias %r, token %s) that Waldur did not "
                "mint and does not bill; it still works after the switch to %s. "
                "Revoke it with POST /key/delete if it is not wanted",
                email,
                key.get("key_name") or "?",
                key.get("key_alias"),
                key.get("token") or "?",
                MEMBER_ROLE,
            )

    def _prune_expired_users(self, users: dict) -> None:
        """Delete released records that can no longer bill any reportable month.

        Runs on a fresh listing, so at most once per membership pass. Without it every
        member ever removed would keep a record on the proxy forever. A record is only
        deleted once it is released and its last period ended before the oldest month
        in the retention window, and only if the plugin created it (``META_CREATED``).
        A user it found on the proxy -- one an operator made by hand and an older agent
        adopted -- is left in place: the plugin releases it but does not delete it.
        So is a record created before the marker existed; it costs only the space.

        Each candidate is read again just before the delete. The listing can be most of
        a pass old by now, and an address re-claimed in the meantime -- the person
        re-added to some resource -- has an open period again; deleting it on the
        strength of the stale listing would take that resource's chat billing with it.

        Pruned records are dropped from ``users`` in place. A failed delete is logged and
        retried on the next pass: the record is released, so leaving it costs nothing but
        the space.
        """
        cutoff = ownership.retention_cutoff(ownership.today(), self.ownership_retention_months)

        def is_expired(record: dict | None) -> bool:
            if record is None:
                return False
            metadata = self._user_metadata(record)
            if metadata.get(META_CREATED) is not True:
                return False
            return ownership.expired(ownership.periods_of(metadata), cutoff)

        candidates = sorted(email for email, record in users.items() if is_expired(record))
        if not candidates:
            return
        try:
            expired = []
            for email in candidates:
                record = self.litellm_client.get_user(email)
                if is_expired(record) and not self._holds_live_chat_account(email, record):
                    expired.append(email)
        except BackendError:
            logger.exception("Unable to re-read expired LiteLLM users; pruning skipped")
            return
        if not expired:
            return
        try:
            self.litellm_client.delete_users(expired)
        except BackendError:
            logger.exception("Unable to delete %d expired LiteLLM user(s)", len(expired))
            return
        logger.info(
            "Deleted %d LiteLLM user(s) released before %s: %s",
            len(expired),
            cutoff,
            ", ".join(expired),
        )
        for email in expired:
            users.pop(email, None)

    def _holds_live_chat_account(self, email: str, record: dict | None) -> bool:
        """Whether the record names an Open WebUI account that still exists.

        The record is the only place that says which account is the person's. Removal
        demotes the account rather than deleting it unless the offering asks otherwise,
        so pruning the record would leave an account the plugin made but no longer
        recognises: on a re-add it could neither re-enable it nor create another under
        the taken address. Such a record stays; it costs the space.
        """
        if self.openwebui_client is None or record is None:
            return False
        account_id = self._user_metadata(record).get(META_CHAT_ACCOUNT)
        if not account_id:
            return False
        try:
            account = self.openwebui_client.find_user(email)
        except BackendError:
            # Cannot tell, so keep it: a record kept is space, one pruned is a lockout.
            logger.exception("Unable to look up the chat account of %s; keeping its record", email)
            return True
        return account is not None and str(account.get("id")) == str(account_id)

    def _invalidate_users_cache(self) -> None:
        """Drop the cached listing after a write that changes it.

        Without this an add followed by a pull inside the same pass would read the
        pre-add listing and report the new member as still missing, which the processor
        would answer by adding them again.
        """
        self._users_cache = None

    def _resource_user_map(self, resource_backend_id: str) -> dict:
        """Return ``{offering_username: email}`` for the users this resource owns.

        Keyed by offering username because that is the currency the membership
        processor diffs in: it compares what this returns against the project team's
        offering usernames. The email is what the proxy is addressed by, so both halves
        of the mapping are needed and both are read back out of the user's metadata
        rather than recomputed -- a person can change their address in Waldur, and the
        record on the proxy is the one that says which address is actually billing.

        Only the open ownership period counts. A removed member's record stays on the
        proxy with their period closed, so it still bills what they used, but they are
        no longer provisioned: listing them would have the membership diff remove them
        again on every pass, and pause and restore act on them.
        """
        found = {}
        for email, record in self._resource_user_records(resource_backend_id).items():
            username = self._user_metadata(record).get(META_USERNAME)
            if username:
                found[str(username)] = email
        return found

    def _resource_user_records(self, resource_backend_id: str) -> dict:
        """Return ``{email: record}`` for the users this resource holds open."""
        return {
            email: record
            for email, record in self._managed_users().items()
            if ownership.current_owner(ownership.periods_of(self._user_metadata(record)))
            == resource_backend_id
        }

    def list_resource_users(self, resource_backend_id: str) -> list:
        """Offering usernames of the people currently provisioned for the resource."""
        return sorted(self._resource_user_map(resource_backend_id))

    def add_users_to_resource(
        self, waldur_resource: WaldurResource, user_ids: set, **kwargs: object
    ) -> set:
        """Provision each new member on the proxy and, if configured, in Open WebUI.

        ``user_ids`` are offering usernames; the addresses come alongside them in
        ``user_emails``, which the membership processor builds from the offering users.
        A member with no address cannot be provisioned at all -- the email *is* the
        identifier both systems agree on -- so they are skipped loudly rather than
        provisioned under something that would never receive their usage.
        """
        backend_id = waldur_resource.backend_id
        if not backend_id:
            logger.warning("No backend_id for resource %s; cannot add users", waldur_resource.uuid)
            return set()
        if not user_ids:
            logger.info("No new users to add")
            return set()

        # The processor threads these through as plain dicts; ``**kwargs: object`` is
        # the base signature, so they are narrowed here rather than trusted.
        user_emails = kwargs.get("user_emails")
        user_emails = user_emails if isinstance(user_emails, dict) else {}
        user_attributes = kwargs.get("user_attributes")
        user_attributes = user_attributes if isinstance(user_attributes, dict) else {}
        # Joining the project opens chat only where chat is granted by membership. Where
        # it follows the key, the person gets no chat until a key is assigned to them
        # (``sync_resource_key_assignees``), and their record says so from the start.
        follows_key = self._chat_follows_keys(waldur_resource)
        added = set()
        for username in sorted(user_ids):
            # ``user_emails`` is only built by the membership processor; the order
            # processor and the service/course-account syncs pass the addresses inside
            # ``user_attributes`` instead. Reading only the former skipped every member
            # on those paths, so a CREATE order provisioned nobody until the next
            # membership pass -- and never, in order-only mode.
            attributes = user_attributes.get(username)
            attributes = attributes if isinstance(attributes, dict) else {}
            raw_email = user_emails.get(username) or attributes.get("email") or ""
            email = chat_accounts.canonical_email(str(raw_email))
            if not email:
                logger.error(
                    "Offering user %s has no email address; LiteLLM and Open WebUI are "
                    "married by email, so they cannot be added to resource %s",
                    username,
                    backend_id,
                )
                continue
            attributes = user_attributes.get(username)
            attributes = attributes if isinstance(attributes, dict) else {}
            full_name = str(attributes.get("full_name") or username)
            day = ownership.today()
            try:
                claim = self._ensure_litellm_user(
                    email, username, full_name, backend_id, chat_follows_key=follows_key, day=day
                )
                if claim is None:
                    continue
            except BackendError:
                logger.exception(
                    "Unable to add user %s (%s) to resource %s", username, email, backend_id
                )
                continue
            if not follows_key:
                try:
                    self._ensure_chat_account(email, full_name, refuse_unowned=True)
                except BackendError:
                    logger.exception(
                        "Unable to give %s (%s) chat on resource %s", username, email, backend_id
                    )
                    if claim != CLAIM_HELD:
                        # Let go of the claim this add opened, so the member reads as
                        # absent and the next pass adds them again, chat included.
                        # Kept, the membership diff would count them as provisioned and
                        # never retry, leaving them without a chat account for good.
                        self._release_after_failed_add(
                            email, backend_id, day, created=claim == CLAIM_CREATED
                        )
                    continue
            added.add(username)
        if added:
            self._invalidate_users_cache()
        return added

    @staticmethod
    def _stamped_by_plugin(metadata: dict) -> bool:
        """Whether this plugin, of any version, ever wrote ownership onto the record.

        An ownership list counts even when empty: trimming and a failed add's undo can
        leave a record the plugin has held with no period at all, and reading that as
        hand-made would refuse the person for good.
        """
        return (
            metadata.get(META_CREATED) is True
            or isinstance(metadata.get(META_OWNERSHIP), list)
            or bool(ownership.periods_of(metadata))
        )

    def _release_after_failed_add(
        self, email: str, backend_id: str, day: str, *, created: bool
    ) -> None:
        """Undo the claim a failed add opened on ``day`` (``ownership.unclaim``).

        A record is deleted only if this add created it and nothing has recorded a chat
        account on it since -- another pass adding the same person at once may have. Any
        other record keeps whatever remains, even no period at all: it may be the only
        thing naming the person's chat account, and ``waldur_created`` lets the next add
        claim it rather than refuse it as hand-made.
        """
        try:
            existing = self.litellm_client.get_user(email)
            if existing is None:
                return
            metadata = self._user_metadata(existing)
            periods = ownership.periods_of(metadata)
            if ownership.current_owner(periods) != backend_id:
                return
            periods = ownership.unclaim(periods, backend_id, day)
            if not periods and created and not metadata.get(META_CHAT_ACCOUNT):
                self.litellm_client.delete_users([email])
            else:
                self.litellm_client.update_user(
                    email, {"metadata": ownership.stamp(metadata, periods)}
                )
        except BackendError:
            # The period stays open, so the membership diff counts the person as
            # provisioned and will not add them again: an operator has to step in.
            logger.exception(
                "Unable to undo the claim on %s after a failed add; the member stays "
                "listed on resource %s without chat until removed and re-added",
                email,
                backend_id,
            )
        finally:
            self._invalidate_users_cache()

    def _ensure_litellm_user(
        self,
        email: str,
        username: str,
        full_name: str,
        backend_id: str,
        *,
        chat_follows_key: bool = False,
        day: str | None = None,
    ) -> str | None:
        """Create or claim the proxy-side user record. None means "not ours to touch".

        Otherwise one of ``CLAIM_CREATED``, ``CLAIM_OPENED`` (a record that existed,
        claimed from released) or ``CLAIM_HELD`` (the resource already held it open).

        A LiteLLM user id is global, and here it is an email address, so one person has
        exactly one record on the proxy no matter how many resources they hold. That is
        the per-person model's load-bearing constraint: usage arriving under an address
        can only be billed to one resource, so a second resource claiming an address
        another one already owns is **refused**, not taken over. Stealing it would move
        the first resource's chat billing onto the second one silently, and the person
        would keep using the chat throughout.

        A record the plugin never stamped -- no ownership at all -- is **refused** too.
        It is a user an operator made by hand, or one the proxy made itself, and
        adopting it put it on the plugin's books: released with the member and, once
        the retention window passed, deleted. The operator deletes it (the next pass
        then creates the plugin's own) or keeps it out of Waldur's hands.

        "Owned" means an open ownership period. A record whose period on another
        resource has closed -- the person was removed there -- is free to claim: the
        claim opens a new period from today, and the closed one keeps billing the days
        before it to the resource the person left. That record carries periods, so the
        plugin stamped it once: it is the plugin's to claim.

        ``chat_follows_key`` stamps an empty ``META_KEY``: chat follows a key here and
        none is assigned yet. An existing stamp is kept -- the metadata is carried over,
        not replaced, so a re-add never loses the key the person holds.
        """
        day = day or ownership.today()
        existing = self.litellm_client.get_user(email)
        if existing is None:
            initial: dict = {META_CREATED: True}
            if chat_follows_key:
                initial[META_KEY] = ""
            self.litellm_client.create_user(
                email,
                user_email=email,
                user_alias=full_name,
                metadata=ownership.stamp(initial, ownership.claim([], backend_id, day), username),
            )
            logger.info("Created LiteLLM user %s for resource %s", email, backend_id)
            return CLAIM_CREATED

        metadata = self._user_metadata(existing)
        periods = ownership.periods_of(metadata)
        if not self._stamped_by_plugin(metadata):
            logger.error(
                "LiteLLM user %s exists but was not created by Waldur; refusing to adopt "
                "it for resource %s. Delete it on the proxy to let the agent create its "
                "own, or leave the person out of Waldur's chat provisioning.",
                email,
                backend_id,
            )
            return None
        owner = ownership.current_owner(periods)
        if owner and owner != backend_id:
            logger.error(
                "LiteLLM user %s is already owned by resource %s; refusing to move it "
                "to %s. A person's usage can only be billed to one resource, so the "
                "chat surface supports one entitlement per person -- terminate the "
                "other resource first.",
                email,
                owner,
                backend_id,
            )
            return None

        # Re-stamped on every add, not only on adoption: the offering username can
        # change (Waldur regenerates it under some policies), and the membership diff
        # is keyed on it, so a stale one would report the member as absent forever.
        # The same write trims periods too old to bill anything, so a person who comes
        # and goes does not grow their record without bound.
        result = CLAIM_HELD if owner == backend_id else CLAIM_OPENED
        periods = ownership.claim(self._trim_ownership(periods, day), backend_id, day)
        if chat_follows_key and META_KEY not in metadata:
            metadata = {**metadata, META_KEY: ""}
        fields = {
            "user_email": email,
            "user_alias": full_name,
            "metadata": ownership.stamp(metadata, periods, username),
        }
        # An existing ``internal_user`` taken on by this add -- one an agent from before
        # members were viewers created -- could mint its own keys. Admin roles are left
        # alone: the operator gave them on purpose, and demoting one would lock them out.
        demoting = existing.get("user_role") == LEGACY_MEMBER_ROLE
        if demoting:
            fields["user_role"] = MEMBER_ROLE
        self.litellm_client.update_user(email, fields)
        logger.info("Claimed existing LiteLLM user %s for resource %s", email, backend_id)
        if demoting:
            self._warn_about_self_minted_keys(email)
        return result

    def _ensure_chat_account(
        self,
        email: str,
        full_name: str | None = None,
        *,
        create_missing: bool = True,
        new_role: str = ROLE_ACTIVE,
        refuse_unowned: bool = False,
    ) -> bool:
        """Make sure the person can sign in to the chat surface, if there is one.

        Under ``sso`` no account is created: the identity provider does that on first
        login. What still runs is the *re-enable*, because a previous removal demoted
        the account and an SSO login into a demoted account does not restore it.

        ``refuse_unowned`` raises when an account under the address is not the person's,
        rather than leaving it be; only the add path asks for it (see there).

        ``create_missing=False`` re-enables only. Restore uses it: an account that is
        not there was not paused by this plugin, and restore has no display name to
        create one under -- it knows the offering username, not the person's name.

        A missing account is created with ``new_role`` and the person's derived password,
        and recorded as theirs; returns whether one was. An existing account is
        re-enabled only if it is the one recorded (or bindable, see ``_owned_chat_account``):
        under ``managed_password``, a ``pending`` account someone registered under the
        address is not the person's.
        """
        if self.openwebui_client is None:
            return False
        account = self.openwebui_client.find_user(email)
        if account is None:
            if not create_missing:
                logger.info("No Open WebUI account for %s; nothing to re-enable", email)
                return False
            if self.account_provisioning != PROVISIONING_MANAGED_PASSWORD:
                logger.info(
                    "No Open WebUI account for %s; it will be created on first sign-in "
                    "through the identity provider",
                    email,
                )
                return False
            self._create_chat_account(email, full_name, new_role)
            return True

        self._reenable_chat_account(email, account, refuse_unowned=refuse_unowned)
        return False

    def _reenable_chat_account(self, email: str, account: dict, *, refuse_unowned: bool) -> None:
        """Promote the person's demoted account; leave one that is not theirs alone."""
        client = self.openwebui_client
        if client is None:
            return
        role = str(account.get("role") or "")
        if role not in (ROLE_ACTIVE, ROLE_DISABLED):
            # An admin who is also a project member: access set outside the plugin,
            # which it neither grants nor takes away (see ``_revoke_chat_access``).
            logger.info("Open WebUI account of %s has role %s; leaving it untouched", email, role)
            return
        owned = self._owned_chat_account(email, account)
        if owned is None:
            if refuse_unowned:
                # The add path. Reporting the member as provisioned here would have the
                # membership diff never retry them, so once an operator sets the cutoff
                # or removes the squatter's account, nothing would give them chat. The
                # caller undoes the claim instead and the next pass tries again.
                msg = (
                    f"The Open WebUI account under {email} is not one Waldur created or "
                    "can adopt; the member gets no chat until it is resolved"
                )
                raise OpenWebUIError(msg)
            return
        if str(owned.get("role")) == ROLE_DISABLED:
            client.set_role(owned, ROLE_ACTIVE)
            logger.info("Re-enabled the Open WebUI account of %s", email)

    def _create_chat_account(self, email: str, full_name: str | None, role: str) -> None:
        """Create the person's account and record it as the plugin's.

        If the record cannot be written, the account is deleted again and the error
        raised: an account the plugin made but did not record would read as someone
        else's from then on, and the person could never be given access. The next pass
        creates it afresh.
        """
        client = self.openwebui_client
        if client is None:
            return
        created = client.create_user(
            email,
            str(full_name or email),
            chat_accounts.derived_password(str(self.password_secret), email),
            role=role,
        )
        account_id = str(created.get("id") or "")
        if not account_id:
            # Left unrecorded it could never be given access; read the id back instead.
            found = client.find_user(email) or {}
            account_id = str(found.get("id") or "")
        if not account_id:
            msg = f"Open WebUI created an account for {email} but returned no id"
            raise OpenWebUIError(msg)
        try:
            if not self._bind_chat_account(email, account_id, created=True):
                msg = f"No LiteLLM user for {email} to record their Open WebUI account on"
                raise LiteLLMBackendError(msg)
        except BackendError:
            logger.exception(
                "Unable to record the new Open WebUI account of %s; deleting it again", email
            )
            try:
                client.delete_user(account_id)
            except BackendError:
                logger.exception(
                    "Unable to delete the unrecorded account %s of %s; it will read as "
                    "someone else's from now on -- delete it in Open WebUI so the agent "
                    "can create the person's account again",
                    account_id,
                    email,
                )
            raise
        logger.info("Created Open WebUI account for %s", email)

    def _bind_chat_account(self, email: str, account_id: str, created: bool = False) -> bool:
        """Record ``account_id`` as the person's account on their LiteLLM user.

        ``created`` says the plugin made the account with the person's derived
        password, which is then theirs to reveal in Waldur (``initial_password``).

        Read fresh, not from the listing: ``/user/update`` replaces the whole metadata,
        and a stale copy would drop an ownership period opened since. False when the
        person has no LiteLLM user -- they are not provisioned, so nothing is theirs.
        """
        record = self.litellm_client.get_user(email)
        if record is None:
            return False
        metadata = self._user_metadata(record)
        updated = {**metadata, META_CHAT_ACCOUNT: account_id}
        if created:
            updated[META_CHAT_CREATED] = account_id
        if updated != metadata:
            self.litellm_client.update_user(email, {"metadata": updated})
            self._invalidate_users_cache()
        return True

    @property
    def issues_initial_passwords(self) -> bool:  # ty: ignore[incompatible-property-override]
        """Whether the plugin creates chat accounts with a password of their own."""
        return (
            self.openwebui_client is not None
            and self.account_provisioning == PROVISIONING_MANAGED_PASSWORD
            and bool(self.password_secret)
        )

    def initial_password(self, username: str) -> str | None:
        """The derived password the plugin created ``username``'s chat account with.

        Only for an account the plugin created and still records as theirs: one it
        bound (IdP-backed, or made by an older agent with the shared password) has a
        password the plugin never knew. None as well when the username matches more
        than one held record, rather than guessing which address the account is under.
        """
        if not self.issues_initial_passwords:
            return None
        candidates = [
            email
            for email, record in self._managed_users().items()
            if self._created_chat_account(self._user_metadata(record), username)
        ]
        if len(candidates) != 1:
            return None
        return chat_accounts.derived_password(str(self.password_secret), candidates[0])

    @staticmethod
    def _created_chat_account(metadata: dict, username: str) -> bool:
        """Whether ``metadata`` is ``username``'s, held, with an account the plugin made."""
        account = metadata.get(META_CHAT_ACCOUNT)
        return (
            str(metadata.get(META_USERNAME) or "") == username
            and ownership.current_owner(ownership.periods_of(metadata)) is not None
            and bool(account)
            and metadata.get(META_CHAT_CREATED) == account
        )

    def _provisioned_before_cutoff(self, metadata: dict) -> bool:
        """Whether the person held an entitlement here before the migration cutoff.

        Only then can an account older than the cutoff be one the plugin made for them.
        Without this, an account someone registered under the address before the
        upgrade -- for a person provisioned only after it -- would be adopted by age.
        A period with no known start predates dated ownership, and so the cutoff.
        """
        cutoff = self.bind_accounts_created_before
        if cutoff is None:
            return False
        if self._stamped_by_plugin(metadata) and metadata.get(META_CREATED) is not True:
            # Stamped, but not by this version: an agent from before the upgrade made
            # or adopted it, so the person was provisioned before it. Read this way, a
            # long-gone member's trimmed periods do not hide that.
            return True
        cutoff_day = datetime.datetime.fromtimestamp(cutoff, tz=datetime.timezone.utc)
        return any(
            period[ownership.PERIOD_FROM] is None
            or period[ownership.PERIOD_FROM] < cutoff_day.date().isoformat()
            for period in ownership.periods_of(metadata)
        )

    def _owned_chat_account(self, email: str, account: dict) -> dict | None:
        """``account`` if it is the person's -- created or bound by the plugin -- else None.

        The recorded id is read fresh from the proxy, so an account created or bound
        earlier in the same pass is recognised. An account that is not the recorded one
        is bound when its origin vouches for the address:

        - under ``sso``, always: the identity provider makes every account, and those
          from LDAP or trusted-header sign-in carry no ``oauth``/``scim`` to tell them
          apart, so demanding one would leave such members unable to be re-added or
          restored. ``ENABLE_SIGNUP=False`` is what keeps anyone else from making one.
        - under ``managed_password``, only when IdP-backed, or older than the migration
          cutoff *and* the person was provisioned before it. Anything else -- a
          self-registered or hand-made account -- is left alone.

        Either way this also rebinds the person's new account after the old one was
        deleted on an earlier removal.
        """
        account_id = str(account.get("id") or "")
        if not account_id:
            return None
        record = self.litellm_client.get_user(email)
        if record is None:
            return None
        metadata = self._user_metadata(record)
        if metadata.get(META_CHAT_ACCOUNT) == account_id:
            return account
        bindable = (
            self.account_provisioning != PROVISIONING_MANAGED_PASSWORD
            or chat_accounts.is_identity_backed(account)
            or (
                self._provisioned_before_cutoff(metadata)
                and chat_accounts.created_before(account, self.bind_accounts_created_before)
            )
        )
        if bindable and self._bind_chat_account(email, account_id):
            logger.info("Bound the existing Open WebUI account of %s", email)
            return account
        logger.warning(
            "The Open WebUI account of %s (%s) was not created by Waldur, nor by the "
            "identity provider, so it is not given access. If it is the person's, "
            "set openwebui.bind_accounts_created_before (an account an older agent "
            "made) or bind it by hand (README: Binding an account by hand).",
            email,
            account_id,
        )
        return None

    def remove_users_from_resource(
        self, waldur_resource: WaldurResource, usernames: set, **kwargs: object
    ) -> list:
        """Revoke a member's chat access and release their LiteLLM record.

        Both halves matter and in this order they are both required: releasing only the
        LiteLLM user leaves the person chatting through the shared key with their usage
        landing on rows nothing reconciles, and demoting only the chat account leaves the
        address owned by a resource the person is no longer entitled to.

        The record is released, not deleted: its closed period is what keeps billing the
        chat usage the person had on this resource before they left.
        """
        del kwargs
        backend_id = waldur_resource.backend_id
        if not usernames:
            logger.info("No users to remove")
            return []

        owned = self._resource_user_map(backend_id) if backend_id else {}
        removed = []
        for username in sorted(usernames):
            email = owned.get(username)
            if email is None:
                # Already absent from the proxy. Reporting it as removed is correct --
                # the desired end state holds -- and reporting a failure instead would
                # have the processor retry it on every pass forever.
                logger.info(
                    "No LiteLLM user for %s on resource %s; nothing to remove",
                    username,
                    backend_id,
                )
                removed.append(username)
                continue
            try:
                self._revoke_chat_access(email, permanent=True)
                self._release_litellm_user(email, backend_id)
            except BackendError:
                logger.exception(
                    "Unable to remove user %s (%s) from resource %s", username, email, backend_id
                )
                continue
            logger.info("Removed user %s (%s) from resource %s", username, email, backend_id)
            removed.append(username)
        if removed:
            self._invalidate_users_cache()
        return removed

    def _trim_ownership(self, periods: list, day: str) -> list:
        """Drop the periods that ended before the retention window."""
        return ownership.trim(
            periods, ownership.retention_cutoff(day, self.ownership_retention_months)
        )

    def _release_litellm_user(self, email: str, backend_id: str) -> None:
        """Close the resource's ownership period on the address's record, as of today.

        Read fresh rather than from the cached listing: the write replaces the whole
        metadata, so writing back a stale copy would drop a period opened since.

        A record that is gone, or that this resource no longer holds open, needs nothing:
        the end state -- not owned by this resource -- already holds.
        """
        existing = self.litellm_client.get_user(email)
        if existing is None:
            return
        metadata = self._user_metadata(existing)
        periods = ownership.periods_of(metadata)
        if ownership.current_owner(periods) != backend_id:
            logger.info(
                "LiteLLM user %s is not held open by resource %s; nothing to release",
                email,
                backend_id,
            )
            return
        day = ownership.today()
        periods = ownership.release(self._trim_ownership(periods, day), backend_id, day)
        self.litellm_client.update_user(
            email, {"metadata": ownership.stamp(metadata, periods)}
        )
        logger.info("Released LiteLLM user %s from resource %s on %s", email, backend_id, day)

    def _revoke_chat_access(self, email: str, *, permanent: bool = False) -> None:
        """End one person's access to the chat surface.

        Demotion by default, deletion only when the offering asks for it *and* the
        entitlement is actually gone -- ``permanent`` is what says so, and only the
        member-removal and terminate paths pass it. A pause is a temporary state, so
        it always demotes however ``delete_accounts_on_removal`` is set: deleting there
        would destroy the person's conversations over an unpaid invoice, and under
        ``sso`` restore creates nothing back, so the loss would be permanent.

        Both forms end access equally; demotion additionally keeps the person's
        conversations so a re-add gives back what they had.

        A missing account is not an error. Under ``sso`` a person may never have signed
        in, and there is nothing to revoke for someone who never had access.
        """
        if self.openwebui_client is None:
            return
        account = self.openwebui_client.find_user(email)
        if account is None:
            return
        role = str(account.get("role") or "")
        if role not in (ROLE_ACTIVE, ROLE_DISABLED):
            # An admin (or any other elevated role) can also be a project member. This
            # plugin only ever grants ``user``, so anything else was set outside it and
            # is not ours to take away: demoting it would lock the operator out of the
            # admin API -- possibly with the very token this agent authenticates with --
            # and restore only ever promotes back to ``user``, so the loss is permanent.
            logger.info(
                "Open WebUI account of %s has role %s; leaving it untouched", email, role
            )
            return
        # Deleted only if it is the person's. Any other account under the address is
        # demoted instead: that ends the access as fully, and destroys nothing the
        # plugin did not make.
        if (
            permanent
            and self.remove_chat_accounts
            and self._owned_chat_account(email, account) is not None
        ):
            self.openwebui_client.delete_user(str(account.get("id")))
            logger.info("Deleted the Open WebUI account of %s", email)
            return
        if role == ROLE_DISABLED:
            # Chat that follows the key closes it for every member without one on
            # every pass; rewriting the role each time would be a write per person.
            return
        self.openwebui_client.set_role(account, ROLE_DISABLED)
        logger.info("Disabled the Open WebUI account of %s", email)

    def _set_chat_access_for_resource(
        self, resource_backend_id: str, *, enabled: bool, key_records: dict | None = None
    ) -> bool:
        """Enable or disable the chat surface for every member of one resource.

        Called from pause and restore. Blocking the resource's keys does **not** stop
        its members chatting: that traffic authenticates as Open WebUI's own shared key,
        which this plugin neither owns nor may block -- blocking it would cut off every
        other tenant on the proxy. So a paused resource has to be paused person by
        person, on the chat side.

        Where chat follows the key, a restore re-enables only the people whose key
        comes back with the resource: one paused on its own keeps their chat closed,
        and someone with no key never had it open. ``key_records`` are the resource's
        keys, read by the caller before it changes them.
        """
        if self.openwebui_client is None:
            return True
        succeeded = True
        try:
            members = self._resource_user_records(resource_backend_id)
        except BackendError:
            # Raising would abort pause/restore before a single key is blocked, and in
            # the membership pass it would also skip the rest of the per-resource work.
            # Report the failure instead and let the caller block the keys anyway.
            logger.exception(
                "Unable to list the users of resource %s; chat access is unchanged",
                resource_backend_id,
            )
            return False
        keys = key_records or {}
        for email in sorted(members):
            metadata = self._user_metadata(members[email])
            if enabled and META_KEY in metadata:
                key = keys.get(str(metadata.get(META_KEY) or ""))
                if key is None or self._is_self_paused(key):
                    continue
            try:
                if enabled:
                    self._ensure_chat_account(email, create_missing=False)
                else:
                    self._revoke_chat_access(email)
            except (BackendError, OpenWebUIError):
                # A pause that half-worked still leaves someone spending past their
                # quota, so this is an error and the caller reports the pause as failed.
                logger.exception(
                    "Unable to %s chat access for %s",
                    "restore" if enabled else "revoke",
                    email,
                )
                succeeded = False
        return succeeded

    # --- chat that follows the key ----------------------------------------------
    #
    # On an offering with a chat surface and per-key management, a person's chat is
    # governed by the key assigned to them rather than by project membership: open
    # while that key serves, closed while it is paused, deleted or assigned to someone
    # else, and limited to the key's models. The key's alias is stamped on the person's
    # LiteLLM user record (``META_KEY``) so the per-key verbs, a resource restore and
    # the usage report can all find it without asking Waldur.
    #
    # Chat traffic still authenticates as Open WebUI's shared key, so nothing on the
    # person's key applies to it at the proxy. Their chat is held to the key's models
    # by Open WebUI group membership, and to the key's limit by Waldur, which meters
    # the person's chat onto the key and pauses it.

    def _chat_follows_keys(self, waldur_resource: WaldurResource) -> bool:
        """Whether this resource's members chat on their key rather than by membership."""
        # Imported here: the core module imports the backend package at load time.
        from waldur_site_agent.common.resource_api_keys import (  # noqa: PLC0415
            manages_api_keys,
        )

        return self.openwebui_client is not None and manages_api_keys(waldur_resource)

    @staticmethod
    def _slot(alias: str) -> int:
        tail = alias.rsplit("-", 1)[-1]
        return int(tail) if tail.isascii() and tail.isdigit() else 0

    def _chat_key_choice(self, assignments: dict, records: dict) -> dict:
        """Return ``{username: alias}``: the one key that carries each person's chat.

        One per person, because chat arrives under an address, not a key, so it can be
        metered onto one key only. Waldur allows a person several keys on a resource;
        their chat follows the lowest-numbered -- the oldest -- of those the proxy
        holds, **whatever its state**. Moving chat to another key while that one is
        paused would let it dodge the key's limit: the paused key's usage drops back to
        its API calls, Waldur resumes it under the limit, the other key is paused in
        turn, and the person's chat never stops.
        """
        candidates: dict = {}
        for alias, username in assignments.items():
            if username and alias in records:
                candidates.setdefault(username, []).append((self._slot(alias), alias))
        return {username: min(options)[1] for username, options in candidates.items()}

    def sync_resource_key_assignees(
        self, waldur_resource: WaldurResource, assignments: dict
    ) -> None:
        """Point each member's chat at the key assigned to them, and open or close it.

        Runs on every membership sync, which is what carries a reassignment (Waldur
        sends no command for one), reconciles a missed command, and catches the
        account that only appeared at the person's first sign-in. A member with no
        key assigned has their chat closed: that is the rule this offering runs under,
        including for people who chatted by membership before key management was on.

        Assignees are matched by offering username, which is stamped on each member's
        record, not by address: the membership diff keys on it too, and an address the
        person changed in Waldur is not the one their record and chat account carry.
        """
        if not self._chat_follows_keys(waldur_resource):
            return
        backend_id = waldur_resource.backend_id
        if not backend_id:
            return
        records = self._resource_keys(
            backend_id, self._uuid_hex(self._client_id(waldur_resource))
        )
        chosen = self._chat_key_choice(assignments, records)
        # Read from Waldur rather than off the keys: the status sync that blocks the
        # keys of a newly paused resource runs after this in the same pass.
        held = getattr(waldur_resource, "paused", None) is True or (
            getattr(waldur_resource, "downscaled", None) is True
        )
        members = self._resource_user_records(backend_id)
        stamped = False
        for email in sorted(members):
            record = members[email]
            username = str(self._user_metadata(record).get(META_USERNAME) or "")
            alias = chosen.get(username, "") if username else ""
            metadata = self._user_metadata(record)
            try:
                if metadata.get(META_KEY) != alias:
                    # Read fresh before the write: ``/user/update`` replaces the whole
                    # metadata, and the listing can predate a write made by another
                    # agent process -- the chat account recorded on the record, which
                    # this would otherwise drop and lock the person out of chat.
                    current = self.litellm_client.get_user(email)
                    if current is not None:
                        self.litellm_client.update_user(
                            email, {"metadata": {**self._user_metadata(current), META_KEY: alias}}
                        )
                        stamped = True
                key = records.get(alias) if alias else None
                # Judged by the key's own pause and Waldur's flag, not by ``blocked``:
                # the keys of a resource restored this pass are still blocked until the
                # status sync, which runs after this one, and reading them as paused
                # would strip the person's model groups that restore does not give back.
                serves = key is not None and not self._is_self_paused(key) and not held
                if serves and key is not None:
                    # Read again just before opening: a pause at the key's limit that
                    # landed since the listing closed this chat, and must stay closed.
                    current = self.litellm_client.get_key(self._require_token(alias, key))
                    if current is None or self._is_self_paused(current):
                        serves = False
                    else:
                        # Its model list as it is now, too: an update may have narrowed it.
                        key = current
                self._apply_key_chat(
                    email, key if serves else None, full_name=record.get("user_alias")
                )
            except BackendError:
                # One person's failure must not leave everyone after them unreconciled;
                # the next pass retries.
                logger.exception("Unable to apply the API key of %s to their chat", email)
        if stamped:
            self._invalidate_users_cache()
            if self.usage_client is not None:
                # A new stamp changes whose chat a key's budget is net of, and a key
                # minted for someone is stamped here, right after the mint: nothing
                # else recomputes it before the next status or limits pass.
                self._write_key_budgets(backend_id, records, None)
        provisioned = {
            str(self._user_metadata(record).get(META_USERNAME) or "") for record in members.values()
        }
        waiting = sorted(set(chosen) - provisioned)
        if waiting:
            logger.info(
                "Key assignee(s) of resource %s have no LiteLLM user on it, so no chat: %s",
                backend_id,
                ", ".join(waiting),
            )

    def _key_holders(self, resource_backend_id: str, alias: str) -> dict:
        """Return ``{email: record}`` of the members whose chat runs on this key."""
        if self.openwebui_client is None or not alias:
            return {}
        return {
            email: record
            for email, record in self._resource_user_records(resource_backend_id).items()
            if self._user_metadata(record).get(META_KEY) == alias
        }

    def _apply_key_chat(
        self, email: str, key: dict | None, *, full_name: str | None = None
    ) -> None:
        """Open the person's chat with the key's models, or close it when ``key`` is None.

        Closed first and groups after; groups first and opened after. Either way a
        failed Open WebUI call leaves the account closed, never serving with the groups
        an earlier, wider key left it in; the error propagates and the next pass retries.
        """
        if key is None:
            self._revoke_chat_access(email)
            self._set_model_groups(email, [])
            return
        models = self._chat_models(key)
        self._set_model_groups(email, models)
        if self._ensure_chat_account(email, full_name, new_role=ROLE_DISABLED):
            # Made closed just now, so the groups above had no account to go on.
            self._set_model_groups(email, models)
            self._ensure_chat_account(email, full_name)

    def _chat_models(self, key: dict) -> list:
        """The models a key allows, as chat sees them.

        An empty ``models`` on a key is every model the proxy serves, which in chat is
        every model of the offering: chat only offers those.
        """
        models = key.get("models")
        names = [str(model) for model in models] if isinstance(models, list) else []
        return names or list(self.models)

    def _set_model_groups(self, email: str, models: list) -> None:
        """Make the person a member of exactly the model groups of ``models``.

        Only the plugin's own groups are touched: those named with its prefix. That
        includes the groups of models since dropped from the offering's ``models``,
        which the person leaves, or the model would stay open to them in chat. Needs the
        offering's ``models`` setting: without it the plugin has no list of models to
        make groups for, and chat model access is left to the operator.

        Adding to a group needs the account to be the person's (``_owned_chat_account``);
        emptying the groups does not, since it only takes access away.
        """
        if self.openwebui_client is None or not self.models:
            return
        account = self.openwebui_client.find_user(email)
        if account is None or not account.get("id"):
            # Under SSO the account appears at first sign-in; the next pass gets it.
            return
        if models and (
            str(account.get("role") or "") not in (ROLE_ACTIVE, ROLE_DISABLED)
            or self._owned_chat_account(email, account) is None
        ):
            # Groups are granted only to the person's own account, and never to an
            # elevated one: its access is set outside the plugin.
            return
        user_id = str(account["id"])
        groups = self._chat_model_groups()
        wanted = {groups[model] for model in models if model in groups}
        current = self.openwebui_client.user_group_ids(user_id) & self._own_model_group_ids()
        # Removals first: a failure part way leaves the person with fewer models, not more.
        for group_id in sorted(current - wanted):
            self.openwebui_client.remove_user_from_group(group_id, user_id)
        for group_id in sorted(wanted - current):
            self.openwebui_client.add_user_to_group(group_id, user_id)

    def _chat_model_groups(self) -> dict:
        """Return ``{model: group id}``, creating the groups and granting their models.

        The grants are written again on every refresh, not only when a group is made:
        setting a model to Public in Open WebUI's admin UI, or editing its access,
        replaces them, and the model would then be open to everyone or to no one.
        Cached like the user listing, so a pass writes them once.
        """
        if self.openwebui_client is None:
            return {}
        now = time.monotonic()
        cached = self._model_groups_cache
        if cached is not None and now - cached[0] < _USER_CACHE_TTL:
            return cached[1]
        existing = {
            str(group.get("name")): str(group["id"])
            for group in self.openwebui_client.list_groups()
            if group.get("id")
        }
        own = {
            group_id
            for name, group_id in existing.items()
            if name.startswith(CHAT_MODEL_GROUP_PREFIX)
        }
        groups = {}
        for model in self.models:
            name = f"{CHAT_MODEL_GROUP_PREFIX}{model}"
            group_id = existing.get(name)
            if group_id is None:
                created = self.openwebui_client.create_group(
                    name, f"Chat access to {model}; membership is managed by Waldur"
                )
                group_id = str(created["id"])
                logger.info("Created Open WebUI group %s", name)
            self.openwebui_client.grant_model_to_group(model, group_id)
            groups[model] = group_id
        own.update(groups.values())
        self._model_groups_cache = (now, groups, frozenset(own))
        return groups

    def _own_model_group_ids(self) -> frozenset:
        """Ids of every group under the plugin's prefix, retired models' included."""
        self._chat_model_groups()
        cached = self._model_groups_cache
        return cached[2] if cached is not None else frozenset()

    # --- usage reporting --------------------------------------------------------

    def _get_usage_report(self, resource_backend_ids: list) -> dict:
        """Usage is reported by the separate ``litellm-usage`` reporting backend."""
        del resource_backend_ids
        return {}
