"""Nextcloud backend for waldur site agent.

Each Waldur resource becomes a Nextcloud Group Folder with its own storage
quota.  A dedicated Nextcloud group controls who can access the folder.
Users added to the resource are added to that group and gain access as soon
as they log in via Keycloak SSO.

Mapping:
  Waldur resource  →  Nextcloud group  +  Group Folder (quota from plan)
  User on resource →  group membership
  Usage reporting  →  Group Folder bytes used

In ``personal`` resource mode (per offering, or per plan) no folder is made:
the resource raises the personal storage quota of each member instead, and
the group only records which users the resource covers.

Mapping (personal):
  Waldur resource  →  Nextcloud group (no folder)
  User on resource →  group membership  +  personal quota (from plan)
  Usage reporting  →  sum of the members' personal bytes used
"""

import logging
import re
from typing import Any
from uuid import UUID

from waldur_api_client.client import AuthenticatedClient
from waldur_api_client.models.offering_user_state import OfferingUserState
from waldur_api_client.models.resource import Resource as WaldurResource
from waldur_api_client.types import Unset
from waldur_site_agent.backend import backends, structures
from waldur_site_agent.backend.exceptions import BackendError, DuplicateResourceError

from waldur_site_agent_nextcloud.client import (
    NextcloudClient,
    _bytes_to_gib,
    _gib_to_bytes,
    is_valid_uid,
)
from waldur_site_agent_nextcloud.exceptions import (
    NextcloudAPIError,
    NextcloudError,
    NextcloudGroupError,
    NextcloudGroupFolderError,
)

logger = logging.getLogger(__name__)

MODE_GROUP_FOLDER = "group_folder"
MODE_PERSONAL = "personal"
RESOURCE_MODES = (MODE_GROUP_FOLDER, MODE_PERSONAL)
# Personal resources have no folder ID, so their backend_id names the group.
PERSONAL_BACKEND_ID_PREFIX = "personal:"

# Personal storage is additive: a user's quota is the base quota plus the
# per-member amount of every personal resource that covers them.  Each personal
# group carries its share in its display name (the "ledger"), so the quota of a
# user can be computed from Nextcloud alone, e.g.
#   "Personal storage 10 GiB per member (waldur: 10737418240 active)".
LEDGER_RE = re.compile(r"\(waldur: (\d+) (active|paused|downscaled)\)\s*$")
STATE_ACTIVE, STATE_PAUSED, STATE_DOWNSCALED = "active", "paused", "downscaled"
DOWNSCALED_BYTES = 1024**3
# storage_billed is a level (GB x members now), accrued by the reporting
# processor into GB-days (or GB-hours) over the month.
BILLED_COMPONENT = "storage_billed"
ACCRUAL_UNITS = {"day": 86400, "hour": 3600}


class NextcloudBackend(backends.BaseBackend):
    """Nextcloud backend implementation for Waldur Site Agent."""

    supports_decreasing_usage = True

    def __init__(
        self,
        nextcloud_settings: dict,
        nextcloud_components: dict[str, dict],
    ) -> None:
        """Initialise the backend.

        Args:
            nextcloud_settings: Must contain ``nextcloud_url``,
                ``admin_username``, ``admin_password``.  Optional keys:
                ``group_prefix`` (default ``"waldur-"``),
                ``default_storage_quota_gb`` (default ``25``),
                ``resource_mode`` (default ``"group_folder"``),
                ``plan_resource_modes`` (plan UUID or name → mode),
                ``personal_quota_on_removal`` (default ``"default"``).
            nextcloud_components: Must contain a ``storage`` component with
                ``accounting_type == "limit"``.
        """
        super().__init__(nextcloud_settings, nextcloud_components)
        self.backend_type = "nextcloud"

        required = ["nextcloud_url", "admin_username", "admin_password"]
        for key in required:
            if key not in nextcloud_settings:
                raise ValueError(f"Missing required Nextcloud setting: {key}")

        if "storage" not in nextcloud_components:
            raise ValueError("Nextcloud backend requires a 'storage' component")

        if nextcloud_components["storage"].get("accounting_type") != "limit":
            raise ValueError(
                "Nextcloud backend storage component must have accounting_type='limit'"
            )

        self.group_prefix: str = nextcloud_settings.get("group_prefix", "waldur-")
        self.default_storage_quota_gb: int = nextcloud_settings.get(
            "default_storage_quota_gb", 25
        )
        self.allow_resharing: bool = nextcloud_settings.get("allow_resharing", False)
        self.preprovision_users: bool = nextcloud_settings.get("preprovision_users", False)
        self.resource_mode: str = nextcloud_settings.get("resource_mode") or MODE_GROUP_FOLDER
        self.plan_resource_modes: dict[str, str] = dict(
            nextcloud_settings.get("plan_resource_modes") or {}
        )
        for mode in [self.resource_mode, *self.plan_resource_modes.values()]:
            if mode not in RESOURCE_MODES:
                raise ValueError(
                    f"Unknown Nextcloud resource mode {mode!r}; use one of {RESOURCE_MODES}"
                )
        # Quota a user goes back to when leaving a personal resource: bytes,
        # or Nextcloud's "default" (instance default quota) or "none".
        on_removal = nextcloud_settings.get("personal_quota_on_removal")
        self.personal_quota_on_removal: str = (
            "default" if on_removal is None else str(on_removal).strip()
        )
        if not (
            self.personal_quota_on_removal in ("default", "none")
            or self.personal_quota_on_removal.isdigit()
        ):
            raise ValueError(
                "Nextcloud setting personal_quota_on_removal must be 'default', 'none' or a "
                f"non-negative number of bytes, not {on_removal!r}"
            )
        # The quota every user has without personal storage; set it to the instance
        # default quota (occ config:app:get files default_quota). Purchases come on top.
        base_gb = nextcloud_settings.get("personal_base_quota_gb", 0)
        if not isinstance(base_gb, int) or isinstance(base_gb, bool) or base_gb < 0:
            raise ValueError(
                "Nextcloud setting personal_base_quota_gb must be a non-negative whole number "
                f"of GiB, not {base_gb!r}"
            )
        self.personal_base_bytes: int = _gib_to_bytes(base_gb)
        # storage_billed is what was ordered for every member *now*. Reported as
        # the month's total, the last pass of the month would decide the whole
        # month (a pause on the 30th bills nothing; 49 members added on the 30th
        # bill a full month), so it is accrued: each pass adds the level times the
        # time since the previous pass (BaseBackend.accrued_usage_components).
        self._accrued: dict[str, int] = {}
        billed = nextcloud_components.get(BILLED_COMPONENT)
        if billed is not None:
            unit = str(billed.get("accrual_unit") or "day")
            if unit not in ACCRUAL_UNITS:
                raise ValueError(
                    f"The {BILLED_COMPONENT} component has accrual_unit {unit!r}; use one of "
                    f"{', '.join(ACCRUAL_UNITS)} (GB-days or GB-hours)"
                )
            self._accrued[BILLED_COMPONENT] = ACCRUAL_UNITS[unit]
        # Accounts are created through user_oidc's provisioning API, which needs the
        # provider id: always for preprovision_users, and for personal resources,
        # because a personal quota needs an account.
        self.uses_personal: bool = MODE_PERSONAL in [
            self.resource_mode,
            *self.plan_resource_modes.values(),
        ]
        self.oidc_provider_id: int | None = None
        if self.preprovision_users or self.uses_personal:
            provider_id = nextcloud_settings.get("oidc_provider_id")
            if provider_id is None:
                raise ValueError(
                    "Nextcloud settings preprovision_users and personal resources require "
                    "oidc_provider_id (the numeric id from 'occ user_oidc:provider')"
                )
            self.oidc_provider_id = int(provider_id)
        # Set once user_oidc's provider configuration has been read and found
        # usable.  A failed check is not cached, so fixing the provider in
        # Nextcloud takes effect on the next sync without restarting the agent.
        self._oidc_provider_ok = False
        # Retry team fetch up to 4 times to handle the race where the create-order
        # event arrives before Waldur commits the initial team membership row.
        self.team_fetch_attempts: int = 4

        self.client = NextcloudClient(
            nextcloud_url=nextcloud_settings["nextcloud_url"],
            admin_username=nextcloud_settings["admin_username"],
            admin_password=nextcloud_settings["admin_password"],
        )

        logger.info(
            "Initialised Nextcloud backend for %s "
            "(group_prefix=%r, default_quota=%d GiB, preprovision_users=%s, "
            "resource_mode=%s, plan_resource_modes=%s)",
            nextcloud_settings["nextcloud_url"],
            self.group_prefix,
            self.default_storage_quota_gb,
            self.preprovision_users,
            self.resource_mode,
            self.plan_resource_modes,
        )

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _group_id(self, waldur_resource: WaldurResource) -> str:
        """Derive a stable Nextcloud group name from the Waldur resource UUID."""
        return f"{self.group_prefix}{waldur_resource.uuid}"

    def _resource_mode(self, waldur_resource: WaldurResource) -> str:
        """Return the mode for a new resource: its plan's mode, else the offering's."""
        if self.plan_resource_modes:
            plan_uuid = getattr(waldur_resource, "plan_uuid", None)
            plan_name = getattr(waldur_resource, "plan_name", None)
            keys = []
            if isinstance(plan_uuid, UUID):
                keys += [str(plan_uuid), plan_uuid.hex]
            elif isinstance(plan_uuid, str):
                keys.append(plan_uuid)
            if isinstance(plan_name, str):
                keys.append(plan_name)
            for key in keys:
                if key in self.plan_resource_modes:
                    return self.plan_resource_modes[key]
        return self.resource_mode

    def _is_personal(self, waldur_resource: WaldurResource) -> bool:
        """Return True for a personal resource.

        A resource that already has a backend_id keeps the kind it was made
        as, so changing the mode settings never turns a folder into personal
        storage; only a new resource takes the configured mode.
        """
        backend_id = waldur_resource.backend_id
        if isinstance(backend_id, str) and backend_id.strip():
            return self._personal_group(backend_id) is not None
        return self._resource_mode(waldur_resource) == MODE_PERSONAL

    @staticmethod
    def _personal_group(resource_backend_id: str | None) -> str | None:
        """Return the group of a personal resource, or None for a group folder."""
        if resource_backend_id and resource_backend_id.startswith(PERSONAL_BACKEND_ID_PREFIX):
            return resource_backend_id[len(PERSONAL_BACKEND_ID_PREFIX):]
        return None

    # ------------------------------------------------------------------
    # Personal storage: the ledger and the additive quota
    # ------------------------------------------------------------------

    @staticmethod
    def _ledger_name(per_member_bytes: int, state: str) -> str:
        """Return the display name that records a personal group's share."""
        gib = per_member_bytes / 1024**3
        size = f"{gib:g} GiB" if gib >= 1 else f"{per_member_bytes} B"
        return f"Personal storage {size} per member (waldur: {per_member_bytes} {state})"

    @staticmethod
    def _parse_ledger(displayname: str) -> tuple[int, str] | None:
        """Return ``(per_member_bytes, state)`` from a ledger display name, or None."""
        match = LEDGER_RE.search(displayname or "")
        return (int(match.group(1)), match.group(2)) if match else None

    @staticmethod
    def _allocation(per_member_bytes: int, state: str) -> int:
        """Return the bytes a personal resource adds to each member's quota."""
        if state == STATE_PAUSED:
            return 0
        if state == STATE_DOWNSCALED:
            return min(per_member_bytes, DOWNSCALED_BYTES)
        return per_member_bytes

    def _read_ledger(self, group_id: str) -> tuple[int, str] | None:
        """Return the ledger of *group_id*, or None if it has none.

        Raises:
            NextcloudAPIError: If the group cannot be read.
        """
        if not isinstance(self.client, NextcloudClient):
            return None
        return self._parse_ledger(self.client.get_group_displaynames(group_id).get(group_id, ""))

    def _read_ledger_or_none(self, group_id: str) -> tuple[int, str] | None:
        """Like _read_ledger, but logs and returns None if the group cannot be read."""
        try:
            return self._read_ledger(group_id)
        except NextcloudAPIError as exc:
            logger.warning("Cannot read the quota record of %s: %s", group_id, exc)
            return None

    def _write_ledger(self, group_id: str, per_member_bytes: int, state: str) -> None:
        """Record *group_id*'s share; raises BackendError if Nextcloud refuses."""
        if not isinstance(self.client, NextcloudClient):
            return
        try:
            self.client.set_group_displayname(group_id, self._ledger_name(per_member_bytes, state))
        except NextcloudGroupError as exc:
            raise BackendError(f"Cannot record the quota of {group_id}: {exc}") from exc

    def _ledger_from_resource(self, waldur_resource: WaldurResource) -> tuple[int, str] | None:
        """Return ``(per_member_bytes, state)`` from what Waldur says about the resource.

        Returns None when the resource's limits were not fetched (some event
        paths list resources with a few fields only): guessing would hand out
        ``default_storage_quota_gb`` instead of what was ordered.
        """
        limits = getattr(waldur_resource, "limits", None)
        if limits is None or isinstance(limits, Unset):
            return None
        backend_limits, _ = self._collect_resource_limits(waldur_resource)
        per_member = _gib_to_bytes(backend_limits["storage"])
        if getattr(waldur_resource, "paused", None) is True:
            return per_member, STATE_PAUSED
        if getattr(waldur_resource, "downscaled", None) is True:
            return per_member, STATE_DOWNSCALED
        return per_member, STATE_ACTIVE

    def _effective_quota(
        self,
        username: str,
        exclude: frozenset[str] = frozenset(),
        extra: dict[str, int] | None = None,
        names: dict[str, str] | None = None,
    ) -> str:
        """Return the quota *username* should have: base + every personal share.

        *exclude* leaves out groups the user is leaving; *extra* adds shares of
        groups the user is about to join; *names* are the personal groups'
        display names when the caller already read them (one read for a whole
        group instead of one per member).  A user whose personal shares add up
        to nothing gets ``personal_quota_on_removal`` when none are left, and the
        base (or Nextcloud's ``default`` without one) when all are paused, so a
        pause never gives an unlimited quota.  A purchase comes on top of the
        base, never instead.

        Raises:
            NextcloudAPIError: If the user's groups or the ledgers cannot be read;
                a quota computed from "could not read" would be wrong.
        """
        if not isinstance(self.client, NextcloudClient):
            return self.personal_quota_on_removal
        groups = [
            g
            for g in self.client.get_user_groups(username)
            if g.startswith(self.group_prefix) and g not in exclude
        ]
        shares = dict(extra or {})
        if groups:
            if names is None:
                names = self.client.get_group_displaynames(self.group_prefix)
            for group_id in groups:
                if group_id in shares:
                    continue
                ledger = self._parse_ledger(names.get(group_id, ""))
                if ledger is not None:  # group folders have no ledger
                    shares[group_id] = self._allocation(*ledger)
        if not shares:
            return self.personal_quota_on_removal
        if sum(shares.values()) == 0:
            # Every share is paused: the user keeps the base, never the removal
            # quota, which may be "none" (unlimited).
            return str(self.personal_base_bytes) if self.personal_base_bytes else "default"
        return str(self.personal_base_bytes + sum(shares.values()))

    def _apply_personal(
        self,
        group_id: str,
        per_member_bytes: int | None = None,
        state: str | None = None,
        deleting: bool = False,
        strict: bool = False,
    ) -> None:
        """Recompute the quota of every member of *group_id*, then record its share.

        A new share (*per_member_bytes* and/or *state*) is recorded in the ledger
        only once every member has the quota it implies.  A pass that fails for
        some member leaves the old record, so the next pass still sees the change
        as pending and tries again (it raises BackendError so the caller can tell).
        Members whose quota is already right cost a read and no write.

        With *deleting*, members are recomputed without this group (it is about
        to go).  With *strict*, a member list that cannot be read, or a quota
        that cannot be set, raises BackendError instead of being logged:
        termination must not delete the group while members still hold its share.
        """
        if not isinstance(self.client, NextcloudClient):
            return
        changing = not deleting and (per_member_bytes is not None or state is not None)
        try:
            names = self.client.get_group_displaynames(self.group_prefix)
        except NextcloudAPIError as exc:
            if strict or changing:
                raise BackendError(f"Cannot read the personal groups: {exc}") from exc
            logger.warning("Cannot read the personal groups: %s", exc)
            return
        pending: tuple[int, str] | None = None
        if changing:
            current = self._parse_ledger(names.get(group_id, ""))
            if per_member_bytes is None:
                if current is None:
                    raise BackendError(f"{group_id} has no recorded quota to change the state of")
                per_member_bytes = current[0]
            target = (per_member_bytes, state or (current[1] if current else STATE_ACTIVE))
            if target != current:
                pending = target
                # Members are computed with the new share before it is recorded.
                names = {**names, group_id: self._ledger_name(*target)}
        try:
            members = self.client.get_group_members(group_id)
        except NextcloudAPIError as exc:
            if strict or pending:
                raise BackendError(f"Cannot read members of {group_id}: {exc}") from exc
            logger.warning("Failed to read members of %s: %s", group_id, exc)
            return
        exclude = frozenset({group_id}) if deleting else frozenset()
        failed: list[str] = []
        for user_id in members:
            # One read gives both the account's backend and its current quota.
            try:
                account = self.client.get_user(user_id) or {}
            except NextcloudAPIError as exc:
                if exc.ocs_statuscode in (404, 998):
                    continue  # the account is gone; nothing holds the share
                logger.warning("Cannot read the account of %s: %s", user_id, exc)
                failed.append(user_id)
                continue
            if not self._is_waldur_account(user_id, account.get("backend")):
                continue
            try:
                self._set_quota(
                    user_id,
                    self._effective_quota(user_id, exclude=exclude, names=names),
                    current=NextcloudClient.storage_of(account)[1],
                )
            except NextcloudAPIError as exc:
                logger.warning("Failed to set quota of user %s: %s", user_id, exc)
                failed.append(user_id)
        if failed and (strict or pending):
            raise BackendError(
                f"Could not set the quota of {', '.join(sorted(failed))} in {group_id}"
                + ("; the new share is recorded once they have it" if pending else "")
            )
        if pending:
            self._write_ledger(group_id, *pending)

    def _set_quota(self, username: str, quota: str, current: int | None = None) -> None:
        """Set *username*'s quota unless it already has exactly that many bytes.

        Nextcloud rate-limits quota changes per calling user (provisioning_api
        ``editUser``: 50 per 10 minutes in Nextcloud 31-35), and the agent always
        calls as the same admin.  Recomputing a group mostly yields the quota a
        member already has, so reading first (not rate-limited) keeps the budget
        for real changes.  *current* is the quota in bytes when the caller has
        already read it.  ``default`` and ``none`` are always written: Nextcloud
        reports both as a byte count or -3, which cannot be told apart from an
        explicit value.

        Raises:
            NextcloudAPIError: If the quota cannot be set.
        """
        if not isinstance(self.client, NextcloudClient):
            return
        if quota.isdigit():
            if current is None:
                try:
                    _, current = self.client.get_user_storage(username)
                except NextcloudAPIError:
                    current = None
            if current == int(quota):
                return
        self.client.set_user_quota(username, quota)

    def _set_personal_state(self, group_id: str, state: str) -> bool:
        """Pause, downscale or restore a personal resource's share; False on failure.

        Status sync calls this on every cycle.  A share already in *state* is left
        alone: an active one is recomputed by limit sync anyway, and a state change
        is recorded only once every member has the quota it implies (see
        _apply_personal), so a recorded state needs no second pass.
        """
        try:
            ledger = self._read_ledger(group_id)
        except NextcloudAPIError as exc:
            logger.warning("Cannot read the quota record of %s: %s", group_id, exc)
            return False
        if ledger is not None and ledger[1] == state:
            return True
        try:
            self._apply_personal(group_id, state=state)
        except BackendError:
            logger.exception("Cannot set personal resource %s to %s", group_id, state)
            return False
        return True

    def _owns_account(self, username: str) -> bool:
        """Return True if *username* is an account of user_oidc, the one Waldur provisions.

        A personal quota is only ever set on such an account: an account of
        another backend with the same name (a local one, say) is not Waldur's
        to change.
        """
        if not isinstance(self.client, NextcloudClient):
            return False
        try:
            backend = self.client.get_user_backend(username)
        except NextcloudAPIError as exc:
            logger.warning("Cannot read the account of %s: %s", username, exc)
            return False
        return self._is_waldur_account(username, backend)

    @staticmethod
    def _is_waldur_account(username: str, backend: object) -> bool:
        """Return True if *backend* is user_oidc; log an account Waldur does not own."""
        if backend != "user_oidc":
            logger.error(
                "Not setting a personal quota on %s: the account belongs to backend %r, "
                "not to user_oidc",
                username,
                backend,
            )
            return False
        return True

    def _members_storage(self, group_id: str) -> tuple[list[str], int, int]:
        """Return the members of *group_id*, their total used bytes and largest quota."""
        if not isinstance(self.client, NextcloudClient):
            return [], 0, 0
        members = self.client.list_group_members(group_id)
        used_total, quota_max = 0, 0
        for user_id in members:
            try:
                used, quota = self.client.get_user_storage(user_id)
            except NextcloudAPIError as exc:
                logger.warning("Failed to read storage of user %s: %s", user_id, exc)
                continue
            used_total += used
            quota_max = max(quota_max, quota)
        return members, used_total, quota_max

    @staticmethod
    def _sanitize_path_component(name: str) -> str:
        """Replace WebDAV-forbidden characters in a mount-point path segment."""
        sanitized = re.sub(r'[/\\:*?"<>|]', "-", name)
        sanitized = re.sub(r"-{2,}", "-", sanitized)
        return sanitized.strip("-. ") or "unnamed"

    def _find_orphaned_folder(self, mount_point: str, group_id: str) -> int | None:
        """Return the ID of a folder with *mount_point* that lacks *group_id*.

        Used by create_resource to recover when the folder was created in a
        previous (partial) attempt but the group was never attached.
        """
        if not isinstance(self.client, NextcloudClient):
            return None
        for folder in self.client.list_group_folders():
            if (
                folder.get("mount_point") == mount_point
                and group_id not in folder.get("groups", {})
            ):
                return int(folder["id"])
        return None

    def _check_oidc_provider(self) -> bool:
        """Return True if accounts can be pre-provisioned for ``oidc_provider_id``.

        user_oidc does not check the ``providerId`` it is given.  For an unknown
        id, or with the provider's "unique user id" setting on, it creates the
        account under a sha256 hash instead of the username.  An account the
        agent cannot name is an account it cannot remove from the group again,
        so pre-provisioning stops until the provider is fixed.

        If the provider listing cannot be read (a user_oidc release without
        the endpoint), the check passes with a warning and the uid comparison
        in :meth:`add_users_to_resource` is the only guard.
        """
        if self._oidc_provider_ok or self.oidc_provider_id is None:
            return self._oidc_provider_ok
        if not isinstance(self.client, NextcloudClient):
            return False
        try:
            provider = self.client.get_oidc_provider(self.oidc_provider_id)
        except NextcloudAPIError as exc:
            logger.warning(
                "Cannot read user_oidc providers to check oidc_provider_id=%d (%s); "
                "pre-provisioning without the check",
                self.oidc_provider_id,
                exc,
            )
            self._oidc_provider_ok = True
            return True
        if provider is None:
            logger.error(
                "oidc_provider_id=%d matches no user_oidc provider in Nextcloud; "
                "not pre-provisioning users (see 'occ user_oidc:provider')",
                self.oidc_provider_id,
            )
            return False
        settings = provider.get("settings") or {}
        if settings.get("uniqueUid"):
            logger.error(
                "user_oidc provider %s (id %d) has 'unique user id' on, so Nextcloud "
                "uids are hashes, not usernames; not pre-provisioning users. Turn it "
                "off: occ user_oidc:provider %s --unique-uid=0",
                provider.get("identifier"),
                self.oidc_provider_id,
                provider.get("identifier"),
            )
            return False
        logger.info(
            "user_oidc provider %s (id %d) maps uid to %r; pre-provisioning enabled",
            provider.get("identifier"),
            self.oidc_provider_id,
            settings.get("mappingUid"),
        )
        self._oidc_provider_ok = True
        return True

    # ------------------------------------------------------------------
    # BaseBackend abstract methods
    # ------------------------------------------------------------------

    def ping(self, raise_exception: bool = False) -> bool:
        """Return True if Nextcloud is reachable and installed."""
        try:
            if not isinstance(self.client, NextcloudClient):
                return False
            is_alive = self.client.ping()
            if not is_alive:
                logger.warning("Nextcloud is not responding correctly")
                if raise_exception:
                    raise BackendError("Nextcloud ping failed")
            return is_alive
        except Exception:
            logger.exception("Nextcloud ping error")
            if raise_exception:
                raise
            return False

    def diagnostics(self) -> bool:
        """Log diagnostics and return True if the backend is operational."""
        logger.info("=== Nextcloud Backend Diagnostics ===")
        logger.info("URL: %s", self.backend_settings["nextcloud_url"])
        logger.info("Group prefix: %s", self.group_prefix)
        logger.info("Default quota: %d GiB", self.default_storage_quota_gb)

        alive = self.ping()
        logger.info("Ping: %s", alive)

        if alive and isinstance(self.client, NextcloudClient):
            folders = self.client.list_group_folders()
            logger.info("Existing group folders: %d", len(folders))

        if self.uses_personal and not self.personal_base_bytes:
            logger.warning(
                "personal_base_quota_gb is not set: purchased personal storage replaces "
                "Nextcloud's default quota instead of coming on top of it. Set it to the "
                "instance default (occ config:app:get files default_quota)."
            )
        logger.info("Pre-provision users: %s", self.preprovision_users)
        if alive and self.preprovision_users:
            provider_ok = self._check_oidc_provider()
            logger.info("user_oidc provider %s usable: %s", self.oidc_provider_id, provider_ok)
            return provider_ok

        return alive

    def list_components(self) -> list[str]:
        """Return the list of component types managed by this backend."""
        return list(self.backend_components.keys())

    def create_resource_with_id(
        self,
        waldur_resource: WaldurResource,
        resource_backend_id: str,
        user_context: dict | None = None,
    ) -> structures.BackendResourceInfo:
        """Override to bypass the base-class flow.

        The base class assumes resource_backend_id is pre-determined, but
        Nextcloud assigns a numeric folder_id at creation time.  We check for
        duplicates ourselves (via the group name) and delegate to create_resource
        so the real folder_id is stored as backend_id.

        Personal resources skip the folder checks: creating one again only
        re-applies the quota, and the Group Folders app may not be installed.
        """
        if isinstance(self.client, NextcloudClient) and not self._is_personal(waldur_resource):
            group_id = self._group_id(waldur_resource)

            # If the folder Waldur recorded still exists and has our group
            # attached, refuse to create a duplicate.
            try:
                folder = self.client.get_group_folder(int(resource_backend_id))
                if group_id in folder.get("groups", {}):
                    raise DuplicateResourceError(resource_backend_id)
            except (NextcloudGroupFolderError, ValueError):
                pass  # Folder is gone or backend_id is not a valid int — proceed

            # Even without the original folder, an orphaned group linked to a
            # *different* folder means a duplicate already exists.
            if self.client.group_exists(group_id):
                for folder in self.client.list_group_folders():
                    if group_id in folder.get("groups", {}):
                        raise DuplicateResourceError(resource_backend_id)
                logger.warning(
                    "Group %s exists without a linked folder; recovering from partial creation",
                    group_id,
                )

        self._pre_create_resource(waldur_resource, user_context)
        backend_resource_info = self.create_resource(waldur_resource, user_context)
        self.post_create_resource(backend_resource_info, waldur_resource, user_context)
        return backend_resource_info

    def _pre_create_resource(
        self,
        waldur_resource: WaldurResource,
        user_context: dict | None = None,
    ) -> None:
        """No-op — group and folder creation happens in create_resource."""

    @staticmethod
    def _team_profiles(
        user_context: dict | None,
    ) -> tuple[set[str], dict[str, str], dict[str, dict[str, str]]]:
        """Return the team's offering usernames, emails and attributes.

        Keyed by the offering username, the name membership sync uses and the
        one the Nextcloud account must carry, not the Waldur username.  Members
        without an offering user in state OK are left out; membership sync adds
        them once they have one.
        """
        usernames: set[str] = set()
        emails: dict[str, str] = {}
        attributes: dict[str, dict[str, str]] = {}
        for member in (user_context or {}).get("team") or []:
            username = getattr(member, "offering_user_username", None)
            if not isinstance(username, str) or not username:
                continue
            if getattr(member, "offering_user_state", None) != OfferingUserState.OK:
                continue
            usernames.add(username)
            email = getattr(member, "email", None)
            full_name = getattr(member, "full_name", None)
            if isinstance(email, str) and email:
                emails[username] = email
            attributes[username] = {
                key: value
                for key, value in (("email", email), ("full_name", full_name))
                if isinstance(value, str) and value
            }
        return usernames, emails, attributes

    def create_resource(
        self,
        waldur_resource: WaldurResource,
        user_context: dict | None = None,
    ) -> structures.BackendResourceInfo:
        """Create a Nextcloud group and a shared Group Folder.

        Steps:
        1. Create a Nextcloud group named ``{prefix}{resource_uuid}``.
        2. Create a Group Folder with the same name as its mount point.
        3. Grant the group access to the folder.
        4. Apply the storage quota from the Waldur plan.

        Returns:
            BackendResourceInfo where ``backend_id`` is the folder's integer ID
            (as a string).  Subsequent operations use this to locate the folder.
        """
        if self._is_personal(waldur_resource):
            return self._create_personal_resource(waldur_resource, user_context)

        group_id = self._group_id(waldur_resource)
        logger.info(
            "Creating Nextcloud resources for Waldur resource %s (group=%s)",
            waldur_resource.uuid,
            group_id,
        )

        if not isinstance(self.client, NextcloudClient):
            raise BackendError("Nextcloud client not initialised")

        project_name_raw = getattr(waldur_resource, "project_name", None) or ""
        uuid_suffix = str(waldur_resource.uuid)[:8]
        resource_name = (
            f"{self._sanitize_path_component(waldur_resource.name or group_id)}-{uuid_suffix}"
        )
        if project_name_raw:
            mount_point = f"{self._sanitize_path_component(project_name_raw)}/{resource_name}"
        else:
            mount_point = resource_name

        try:
            self.client.create_group(group_id)
        except NextcloudGroupError as exc:
            raise BackendError(f"Failed to create Nextcloud group: {exc}") from exc

        try:
            folder_id = self.client.create_group_folder(mount_point)
        except NextcloudGroupFolderError as exc:
            # May be a duplicate mount point from a previous partial creation.
            folder_id = self._find_orphaned_folder(mount_point, group_id)
            if folder_id is None:
                raise BackendError(
                    f"Failed to create Nextcloud group folder for '{mount_point}'"
                ) from exc
            logger.warning(
                "Found orphaned folder %d for '%s'; recovering from partial creation",
                folder_id, mount_point,
            )

        try:
            self.client.add_group_to_folder(folder_id, group_id)
        except NextcloudGroupFolderError as exc:
            raise BackendError(
                f"Failed to assign group to folder: {exc}"
            ) from exc

        if not self.allow_resharing:
            try:
                self.client.set_group_permissions(folder_id, group_id, 15)
            except NextcloudGroupFolderError as exc:
                logger.warning(
                    "Failed to restrict resharing for folder %d: %s", folder_id, exc
                )

        # Apply quota from plan limits
        backend_limits, waldur_limits = self._collect_resource_limits(waldur_resource)
        storage_gb = backend_limits.get("storage", self.default_storage_quota_gb)
        try:
            self.client.set_folder_quota(folder_id, _gib_to_bytes(storage_gb))
        except NextcloudGroupFolderError as exc:
            logger.warning("Failed to set quota for folder %d: %s", folder_id, exc)

        logger.info(
            "Created Nextcloud folder %d ('%s') for resource %s with %d GiB quota",
            folder_id,
            mount_point,
            waldur_resource.uuid,
            storage_gb,
        )

        # Add project team members immediately so access is instant rather than
        # waiting for the next membership-sync poll cycle.
        usernames, user_emails, user_attributes = self._team_profiles(user_context)
        logger.info(
            "Team members at resource creation: count=%d, usernames=%s",
            len(usernames),
            sorted(usernames),
        )
        # Same path as membership sync, so preprovision_users also covers the
        # team at creation (otherwise Nextcloud answers OCS 103 for users who
        # have not logged in yet).
        if usernames:
            self.add_users_to_resource(
                waldur_resource,
                usernames,
                user_emails=user_emails,
                user_attributes=user_attributes,
            )

        return structures.BackendResourceInfo(
            backend_id=str(folder_id),
            limits=waldur_limits,
        )

    def _create_personal_resource(
        self,
        waldur_resource: WaldurResource,
        user_context: dict | None = None,
    ) -> structures.BackendResourceInfo:
        """Create a personal-storage resource: a group and no folder.

        Each team member gets a Nextcloud account if they have none yet, the
        plan's quota as personal quota, and joins the group.

        Returns:
            BackendResourceInfo where ``backend_id`` is ``personal:<group>``.
        """
        group_id = self._group_id(waldur_resource)
        if not isinstance(self.client, NextcloudClient):
            raise BackendError("Nextcloud client not initialised")

        try:
            self.client.create_group(group_id)
        except NextcloudGroupError as exc:
            raise BackendError(f"Failed to create Nextcloud group: {exc}") from exc

        backend_limits, waldur_limits = self._collect_resource_limits(waldur_resource)
        per_member, state = self._ledger_from_resource(waldur_resource) or (
            _gib_to_bytes(backend_limits["storage"]),
            STATE_ACTIVE,
        )
        self._write_ledger(group_id, per_member, state)
        logger.info(
            "Created personal storage resource %s (group=%s, quota=%d GiB)",
            waldur_resource.uuid,
            group_id,
            backend_limits["storage"],
        )

        usernames, user_emails, user_attributes = self._team_profiles(user_context)
        self.add_users_to_resource(
            waldur_resource,
            usernames,
            user_emails=user_emails,
            user_attributes=user_attributes,
        )

        return structures.BackendResourceInfo(
            backend_id=f"{PERSONAL_BACKEND_ID_PREFIX}{group_id}",
            limits=waldur_limits,
        )

    def _pull_personal_resource(
        self, resource_backend_id: str, group_id: str
    ) -> structures.BackendResourceInfo | None:
        """Pull the members, usage and quota of a personal resource."""
        if not isinstance(self.client, NextcloudClient):
            return None
        if not self.client.group_exists(group_id):
            logger.warning("Group %s of personal resource not found", group_id)
            return None

        members, used_bytes, _ = self._members_storage(group_id)
        ledger = self._read_ledger_or_none(group_id)
        per_member_gib = int(_bytes_to_gib(ledger[0])) if ledger else 0
        return structures.BackendResourceInfo(
            backend_id=resource_backend_id,
            limits={"storage": per_member_gib},
            usage={"TOTAL_ACCOUNT_USAGE": self._personal_usage(ledger, members, used_bytes)},
            users=members,
        )

    def _pull_backend_resource(
        self, resource_backend_id: str
    ) -> structures.BackendResourceInfo | None:
        """Pull current state of a group folder from Nextcloud."""
        logger.info("Pulling Nextcloud folder %s", resource_backend_id)

        if not isinstance(self.client, NextcloudClient):
            return None

        personal_group = self._personal_group(resource_backend_id)
        if personal_group:
            return self._pull_personal_resource(resource_backend_id, personal_group)

        try:
            folder = self.client.get_group_folder(int(resource_backend_id))
        except (NextcloudGroupFolderError, ValueError):
            logger.warning("Group folder %s not found", resource_backend_id)
            return None

        quota_bytes = int(folder.get("quota", -3))
        storage_gb = _bytes_to_gib(quota_bytes) if quota_bytes > 0 else 0
        usage_bytes = int(folder.get("size", 0))

        users: list[str] = []
        for gid in folder.get("groups", {}):
            users.extend(self.client.list_group_members(gid))

        return structures.BackendResourceInfo(
            backend_id=resource_backend_id,
            limits={"storage": storage_gb},
            usage={
                "TOTAL_ACCOUNT_USAGE": {
                    "storage": _bytes_to_gib(usage_bytes),
                }
            },
            users=users,
        )

    def delete_resource(
        self,
        waldur_resource: WaldurResource,
        **kwargs: str,
    ) -> str | None:
        """Delete the group folder and associated Nextcloud group.

        Overrides the base class directly (rather than delegating to
        client.delete_resource) because two separate objects — folder and
        group — must be destroyed and the group_id is derived from the
        Waldur resource UUID, which is not available to the client layer.
        The base-class soft_delete path does not apply to Nextcloud.
        _pre_delete_resource and post_delete_resource hooks are still called.
        """
        del kwargs
        resource_backend_id = waldur_resource.backend_id
        group_id = self._group_id(waldur_resource)

        if not resource_backend_id or not resource_backend_id.strip():
            logger.warning("Empty backend_id for resource %s, skipping", waldur_resource.uuid)
            return None

        if not isinstance(self.client, NextcloudClient):
            return None

        self._pre_delete_resource(waldur_resource)

        if self._is_personal(waldur_resource):
            # No folder; members lose this resource's share.  Raises (and so keeps
            # the group for the retry) if any member could not be recomputed.
            self._apply_personal(group_id, deleting=True, strict=True)
        else:
            try:
                self.client.delete_group_folder(int(resource_backend_id))
                logger.info("Deleted group folder %s", resource_backend_id)
            except (NextcloudGroupFolderError, ValueError):
                logger.exception("Failed to delete folder %s", resource_backend_id)

        try:
            self.client.delete_group(group_id)
            logger.info("Deleted group %s", group_id)
        except NextcloudGroupError:
            logger.exception("Failed to delete group %s", group_id)

        self.post_delete_resource(waldur_resource)
        return None

    def add_users_to_resource(
        self,
        waldur_resource: WaldurResource,
        user_ids: set[str],
        **kwargs: dict,
    ) -> set[str]:
        """Add users to the Nextcloud group that controls folder access.

        When ``preprovision_users`` is enabled, creates the Nextcloud account
        through user_oidc's provisioning API before adding the user to the
        group.  This solves the race condition where a user purchases access
        before their first OIDC login.

        For a personal resource the account is always created (a quota needs
        one) and gets the plan's quota as personal quota.  A user whose quota
        cannot be set is not reported as added, so membership sync retries.

        Returns the set of usernames successfully added.
        """
        group_id = self._group_id(waldur_resource)
        if not isinstance(self.client, NextcloudClient):
            return set()

        user_emails = kwargs.get("user_emails")
        user_emails = user_emails if isinstance(user_emails, dict) else {}
        user_attributes = kwargs.get("user_attributes")
        user_attributes = user_attributes if isinstance(user_attributes, dict) else {}

        # For a personal resource: this group's share (from Waldur, else from the
        # ledger), recorded in the ledger so other resources see it too.
        personal_share: int | None = None
        if self._is_personal(waldur_resource):
            ledger = self._ledger_from_resource(waldur_resource)
            try:
                recorded = self._read_ledger(group_id)
                if ledger is not None and ledger != recorded:
                    # Waldur knows a newer share (size or state): record it and
                    # give the members already in the group the new quota too.
                    self._apply_personal(group_id, *ledger)
                elif ledger is None:
                    ledger = recorded
            except (BackendError, NextcloudAPIError) as exc:
                logger.warning("Cannot record the share of %s: %s", group_id, exc)
                return set()
            if ledger is None:
                logger.warning(
                    "Limits of personal resource %s were not fetched; leaving %s for "
                    "membership sync",
                    group_id,
                    sorted(user_ids),
                )
                return set()
            personal_share = self._allocation(*ledger)

        # A quota needs an account, so personal resources always create it.
        create_accounts = (
            (self.preprovision_users or personal_share is not None)
            and self.oidc_provider_id is not None
            and bool(user_ids)
            and self._check_oidc_provider()
        )
        added: set[str] = set()
        for username in user_ids:
            if not is_valid_uid(username):
                logger.error(
                    "Not adding %r to group %s: not a valid Nextcloud user id", username, group_id
                )
                continue
            if create_accounts and self.oidc_provider_id is not None:
                attributes = user_attributes.get(username) or {}
                email = str(user_emails.get(username) or attributes.get("email") or "")
                display_name = str(attributes.get("full_name") or "")
                try:
                    uid = self.client.create_user(
                        username,
                        self.oidc_provider_id,
                        email=email,
                        display_name=display_name,
                    )
                except NextcloudAPIError as exc:
                    logger.warning(
                        "Failed to pre-provision user %s (%s); attempting group add anyway",
                        username,
                        exc,
                    )
                else:
                    if uid != username:
                        # Group access granted to this uid could never be
                        # revoked: removal goes by username.
                        logger.error(
                            "user_oidc created the account for %s as %r, not as the "
                            "username; check oidc_provider_id and turn off 'unique user "
                            "id'. Not adding it to group %s. Remove the stray account "
                            "with: occ user:delete %s",
                            username,
                            uid,
                            group_id,
                            uid,
                        )
                        continue
            if personal_share is not None:
                if not self._owns_account(username):
                    continue
                try:
                    self._set_quota(
                        username, self._effective_quota(username, extra={group_id: personal_share})
                    )
                except NextcloudAPIError as exc:
                    logger.warning(
                        "Failed to set quota of user %s for personal resource %s: %s",
                        username, group_id, exc,
                    )
                    continue
            try:
                self.client.add_user_to_group(username, group_id)
                added.add(username)
            except NextcloudGroupError:
                logger.exception("Failed to add user %s to group %s", username, group_id)
                if personal_share is not None:
                    # Not a member, so no removal would ever take the share back.
                    try:
                        self._set_quota(
                            username,
                            self._effective_quota(username, exclude=frozenset({group_id})),
                        )
                    except NextcloudAPIError as exc:
                        logger.warning("Failed to reset quota of user %s: %s", username, exc)
        return added

    def remove_users_from_resource(
        self,
        waldur_resource: WaldurResource,
        usernames: set[str],
        **kwargs: dict,
    ) -> list[str]:
        """Remove users from the Nextcloud group.

        For a personal resource the user loses this resource's share; other
        personal resources still count, and with none left the quota goes back
        to ``personal_quota_on_removal``.

        Returns a list of usernames successfully removed.
        """
        group_id = self._group_id(waldur_resource)
        if not isinstance(self.client, NextcloudClient):
            return []

        personal = self._is_personal(waldur_resource)
        removed: list[str] = []
        for username in usernames:
            if not is_valid_uid(username):
                logger.error(
                    "Not removing %r from group %s: not a valid Nextcloud user id",
                    username,
                    group_id,
                )
                continue
            if personal and self._owns_account(username):
                # Take this resource's share away before leaving the group: a user
                # who left keeps no record here, so a failure afterwards would never
                # be retried.  Other personal resources still count.
                try:
                    self._set_quota(
                        username, self._effective_quota(username, exclude=frozenset({group_id}))
                    )
                except NextcloudAPIError as exc:
                    logger.warning("Failed to reset quota of user %s: %s", username, exc)
                    continue
            try:
                self.client.remove_user_from_group(username, group_id)
                removed.append(username)
            except NextcloudGroupError:
                logger.exception("Failed to remove user %s from group %s", username, group_id)
        return removed

    def add_user(
        self,
        waldur_resource: WaldurResource,
        username: str,
        **kwargs: Any,
    ) -> bool:
        """Add a single user to the Nextcloud group.

        The STOMP user_role event handler calls this singular form. The
        base-class fallback delegates to ``client.get_association`` which
        always returns ``None`` for Nextcloud, so no OCS call is ever made.
        Delegate to the batch method which handles the OCS API call.
        """
        return bool(self.add_users_to_resource(waldur_resource, {username}, **kwargs))

    def remove_user(
        self,
        waldur_resource: WaldurResource,
        username: str,
        **kwargs: str,
    ) -> bool:
        """Remove a single user from the Nextcloud group.

        The STOMP user_role event handler calls this singular form. The
        base-class fallback calls ``client.get_association`` which always
        returns ``None`` for Nextcloud, so the deletion is silently skipped.
        Delegate to the batch method which handles the OCS API call.
        """
        return username in self.remove_users_from_resource(waldur_resource, {username})

    def accrued_usage_components(self) -> dict[str, int]:
        """storage_billed is reported as a level and accrued by the reporting processor."""
        return dict(self._accrued)

    def _personal_usage(
        self, ledger: tuple[int, str] | None, members: list[str], used_bytes: int
    ) -> dict[str, float]:
        """Return the usage of a personal resource.

        ``storage`` is the members' used bytes, for information only (it counts
        a user once per resource and includes Nextcloud's skeleton files).
        ``storage_billed``, if the offering has that component, is what was
        ordered: the per-member amount times the number of members, and 0
        while paused.  It is a level, which the reporting processor accrues
        into GB-days (see accrued_usage_components).
        """
        usage = {"storage": _bytes_to_gib(used_bytes)}
        if BILLED_COMPONENT in self.backend_components:
            if ledger is None:
                # Billing 0 for a share we cannot see would under-charge without
                # a trace; leave the component out, so the accrual keeps its
                # checkpoint and the next pass bills the gap.
                logger.error(
                    "No recorded share for a personal resource; not reporting storage_billed"
                )
                return usage
            per_member, state = ledger
            billed = 0 if state == STATE_PAUSED else per_member * len(members)
            usage["storage_billed"] = _bytes_to_gib(billed)
        return usage

    def _get_usage_report(self, resource_backend_ids: list[str]) -> dict:
        """Return storage usage for the given folder IDs.

        Returns:
            Mapping of folder_id (str) → usage dict with TOTAL_ACCOUNT_USAGE.
        """
        report: dict = {}
        if not isinstance(self.client, NextcloudClient):
            return report

        for folder_id_str in resource_backend_ids:
            try:
                personal_group = self._personal_group(folder_id_str)
                if personal_group:
                    # Strict reads: billing must not count "could not read" as "no
                    # members" (the resource is left out of this report instead).
                    members = self.client.get_group_members(personal_group)
                    _, usage_bytes, _ = self._members_storage(personal_group)
                    usage = self._personal_usage(
                        self._read_ledger(personal_group), members, usage_bytes
                    )
                else:
                    usage_bytes = self.client.get_folder_usage(int(folder_id_str))
                    usage = {"storage": _bytes_to_gib(usage_bytes)}
                storage_gb = _bytes_to_gib(usage_bytes)
                report[folder_id_str] = {"TOTAL_ACCOUNT_USAGE": usage}
                logger.info(
                    "Folder %s using %.2f GiB", folder_id_str, storage_gb
                )
            except Exception:
                logger.exception(
                    "Usage report failed for folder %s, omitting from report",
                    folder_id_str,
                )

        return report

    def _collect_resource_limits(
        self, waldur_resource: WaldurResource
    ) -> tuple[dict[str, int], dict[str, int]]:
        """Extract storage limits from the Waldur resource's plan."""
        storage_gb = self.default_storage_quota_gb

        if waldur_resource.limits and "storage" in waldur_resource.limits:
            storage_gb = waldur_resource.limits["storage"]

        limits = {"storage": storage_gb}
        return limits, limits

    def set_resource_limits(
        self, resource_backend_id: str, limits: dict[str, int]
    ) -> str | None:
        """Update the Group Folder's storage quota, or the members' personal quota."""
        if not isinstance(self.client, NextcloudClient):
            return None

        storage_gb = limits.get("storage", self.default_storage_quota_gb)
        personal_group = self._personal_group(resource_backend_id)
        if personal_group:
            self._apply_personal(personal_group, per_member_bytes=_gib_to_bytes(storage_gb))
            logger.info(
                "Updated the personal share of %s to %d GiB per member", personal_group, storage_gb
            )
            return None
        try:
            self.client.set_folder_quota(int(resource_backend_id), _gib_to_bytes(storage_gb))
            logger.info(
                "Updated folder %s quota to %d GiB", resource_backend_id, storage_gb
            )
        except (NextcloudGroupFolderError, ValueError) as exc:
            raise BackendError(f"Failed to set folder quota: {exc}") from exc

        return None

    def get_resource_limits(self, resource_backend_id: str) -> dict[str, int]:
        """Return current storage quota in GiB for the folder."""
        if not isinstance(self.client, NextcloudClient):
            return {}

        personal_group = self._personal_group(resource_backend_id)
        if personal_group:
            ledger = self._read_ledger_or_none(personal_group)
            return {"storage": int(_bytes_to_gib(ledger[0])) if ledger else 0}
        return self.client.get_resource_limits(resource_backend_id)

    def sync_resource_limits(
        self, waldur_resource: WaldurResource, waldur_rest_client: AuthenticatedClient
    ) -> None:
        """Push Waldur plan limits to Nextcloud; skip when paused or downscaled.

        Waldur is the source of truth for Nextcloud quotas — users cannot
        set their own quotas, so we always push plan limits from Waldur to
        the Group Folder. When paused or downscaled the quota is intentionally
        reduced; skip the sync so the low quota is not overwritten.
        """
        if not isinstance(self.client, NextcloudClient):
            return

        if not isinstance(waldur_resource.backend_id, str):
            return

        is_paused = getattr(waldur_resource, "paused", False)
        is_downscaled = getattr(waldur_resource, "downscaled", False)

        if is_paused or is_downscaled:
            logger.debug(
                "Skipping limit sync for folder %s (paused=%s, downscaled=%s)",
                waldur_resource.backend_id, is_paused, is_downscaled,
            )
            return

        limits, _ = self._collect_resource_limits(waldur_resource)
        self.set_resource_limits(waldur_resource.backend_id, limits)

    def downscale_resource(self, resource_backend_id: str) -> bool:
        """Reduce quota to 1 GiB (minimum usable state)."""
        if not isinstance(self.client, NextcloudClient):
            return False
        personal_group = self._personal_group(resource_backend_id)
        if personal_group:
            return self._set_personal_state(personal_group, STATE_DOWNSCALED)
        try:
            self.client.set_folder_quota(int(resource_backend_id), _gib_to_bytes(1))
            logger.info("Downscaled folder %s to 1 GiB", resource_backend_id)
            return True
        except (NextcloudError, ValueError):
            logger.exception("Failed to downscale folder %s", resource_backend_id)
            return False

    def pause_resource(self, resource_backend_id: str) -> bool:
        """Pause is not directly supported — sets quota to 0."""
        if not isinstance(self.client, NextcloudClient):
            return False
        personal_group = self._personal_group(resource_backend_id)
        if personal_group:
            return self._set_personal_state(personal_group, STATE_PAUSED)
        try:
            self.client.set_folder_quota(int(resource_backend_id), 0)
            logger.info("Paused folder %s (quota=0)", resource_backend_id)
            return True
        except (NextcloudError, ValueError):
            logger.exception("Failed to pause folder %s", resource_backend_id)
            return False

    def restore_resource(self, resource_backend_id: str) -> bool:
        """Give a paused or downscaled personal resource its share back.

        No-op for group folders: their quota is synced via sync_resource_limits.
        """
        personal_group = self._personal_group(resource_backend_id)
        if personal_group and isinstance(self.client, NextcloudClient):
            return self._set_personal_state(personal_group, STATE_ACTIVE)
        return False

    def get_resource_metadata(self, resource_backend_id: str) -> dict:
        """Return Nextcloud-specific metadata for the folder."""
        if not isinstance(self.client, NextcloudClient):
            return {}
        personal_group = self._personal_group(resource_backend_id)
        if personal_group:
            members, used_bytes, _ = self._members_storage(personal_group)
            ledger = self._read_ledger_or_none(personal_group)
            return {
                "resource_mode": MODE_PERSONAL,
                "group": personal_group,
                "members": members,
                "size_bytes": used_bytes,
                "per_member_bytes": ledger[0] if ledger else None,
                "state": ledger[1] if ledger else None,
            }
        try:
            folder = self.client.get_group_folder(int(resource_backend_id))
            return {
                "folder_id": folder.get("id"),
                "mount_point": folder.get("mount_point"),
                "groups": list(folder.get("groups", {}).keys()),
                "size_bytes": folder.get("size", 0),
                "quota_bytes": folder.get("quota", -3),
            }
        except (NextcloudGroupFolderError, ValueError):
            return {}
