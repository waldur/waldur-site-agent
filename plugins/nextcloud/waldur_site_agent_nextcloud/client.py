"""Nextcloud client for waldur site agent.

Communicates with Nextcloud via OCS API v2 and the Group Folders app API.
Each Waldur resource maps to a Nextcloud Group + Group Folder, giving
per-folder quota without touching per-user quotas.
"""

import contextlib
import logging
import re
from typing import Any
from urllib.parse import quote

import httpx
from waldur_site_agent.backend.clients import BaseClient
from waldur_site_agent.backend.structures import Association, ClientResource

from waldur_site_agent_nextcloud.exceptions import (
    NextcloudAPIError,
    NextcloudAuthError,
    NextcloudGroupError,
    NextcloudGroupFolderError,
)

logger = logging.getLogger(__name__)

_GIB = 1024**3

# Characters Nextcloud accepts in a uid (``OC\User\Manager::validateUserId``).
_VALID_UID = re.compile(r"^[a-zA-Z0-9 _.@\-']+$")


def is_valid_uid(username: str) -> bool:
    """Return True if Nextcloud would accept *username* as a uid."""
    return (
        bool(_VALID_UID.match(username))
        and username.strip() == username
        and username not in (".", "..")
    )


def _seg(value: object) -> str:
    """Escape *value* as a single URL path segment.

    Usernames and group ids come from Waldur; unescaped, a ``/``, ``..``,
    ``?`` or ``#`` in one would send the admin request to another endpoint.
    """
    return quote(str(value), safe="")


def _bytes_to_gib(value: int) -> float:
    """Convert bytes to GiB rounded to 2 decimal places."""
    return round(value / _GIB, 2) if value > 0 else 0.0


def _gib_to_bytes(value: int) -> int:
    """Convert GiB to bytes."""
    return int(value) * _GIB


class NextcloudClient(BaseClient):
    """Client for the Nextcloud OCS and Group Folders APIs."""

    def __init__(
        self, nextcloud_url: str, admin_username: str, admin_password: str
    ) -> None:
        """Initialise client with admin credentials.

        Args:
            nextcloud_url: Base URL of the Nextcloud instance (no trailing slash).
            admin_username: Admin account username.
            admin_password: Admin account password.
        """
        super().__init__()
        self.nextcloud_url = nextcloud_url.rstrip("/")
        self.ocs_base = f"{self.nextcloud_url}/ocs/v2.php"
        self.gf_base = f"{self.nextcloud_url}/apps/groupfolders/folders"
        self.session = httpx.Client(
            auth=(admin_username, admin_password),
            headers={"OCS-APIRequest": "true", "Accept": "application/json"},
            timeout=30.0,
        )

    # ------------------------------------------------------------------
    # HTTP helper
    # ------------------------------------------------------------------

    def _make_request(self, method: str, url: str, **kwargs: Any) -> httpx.Response:
        """Execute an HTTP request with shared auth and headers.

        Args:
            method: HTTP method (GET, POST, DELETE, …).
            url: Full URL to request.
            **kwargs: Extra arguments forwarded to ``httpx.request``.

        Returns:
            The HTTP response.

        Raises:
            NextcloudAuthError: On 401 responses.
            NextcloudAPIError: On other HTTP or connection errors.
        """
        try:
            response = self.session.request(method, url, **kwargs)
            if response.status_code == 401:
                raise NextcloudAuthError("Authentication failed with Nextcloud API")
            response.raise_for_status()
        except httpx.HTTPError as exc:
            if isinstance(exc, httpx.ConnectError):
                raise NextcloudAPIError(
                    f"Cannot connect to Nextcloud at {self.nextcloud_url}"
                ) from exc
            details = ""
            ocs_statuscode = None
            if isinstance(exc, httpx.HTTPStatusError):
                with contextlib.suppress(Exception):
                    details = f" | {exc.response.status_code} | {exc.response.text[:500]}"
                with contextlib.suppress(Exception):
                    ocs_statuscode = exc.response.json()["ocs"]["meta"]["statuscode"]
            raise NextcloudAPIError(
                f"API request failed: {exc}{details}", ocs_statuscode=ocs_statuscode
            ) from exc

        return response

    def _parse_ocs(self, response: httpx.Response) -> Any:
        """Parse an OCS v2 response and return the ``data`` field.

        Raises:
            NextcloudAPIError: If the OCS status code indicates failure.
        """
        body = response.json()
        ocs = body.get("ocs", {})
        meta = ocs.get("meta", {})
        code = meta.get("statuscode", 0)
        if code not in (100, 200):
            raise NextcloudAPIError(
                f"OCS error {code}: {meta.get('message', 'unknown error')}",
                ocs_statuscode=code,
            )
        return ocs.get("data")

    def ping(self) -> bool:
        """Return True if Nextcloud is reachable and reports installed=true."""
        try:
            response = self._make_request(
                "GET", f"{self.nextcloud_url}/status.php"
            )
            return response.status_code == 200 and response.json().get(
                "installed", False
            )
        except (NextcloudAPIError, NextcloudAuthError):
            return False

    # ------------------------------------------------------------------
    # User management
    # ------------------------------------------------------------------

    def user_exists(self, username: str) -> bool:
        """Return True if the user account exists in Nextcloud.

        Only "user does not exist" (OCS 404, or 998 on OCS v1) means False.
        Any other failure -- a 5xx, a timeout -- raises, so that a caller does
        not take an existing account for a missing one.

        Raises:
            NextcloudAPIError: If existence could not be determined.
        """
        try:
            self._make_request("GET", f"{self.ocs_base}/cloud/users/{_seg(username)}")
            return True
        except NextcloudAuthError:
            raise
        except NextcloudAPIError as exc:
            if exc.ocs_statuscode in (404, 998):
                return False
            raise

    def get_user(self, username: str) -> dict:
        """Return user details dict.

        Raises:
            NextcloudAPIError: If the user does not exist or the call fails.
        """
        response = self._make_request("GET", f"{self.ocs_base}/cloud/users/{_seg(username)}")
        return self._parse_ocs(response)

    def get_oidc_provider(self, provider_id: int) -> dict | None:
        """Return user_oidc's configuration of the provider *provider_id*.

        Reads the admin-only ``GET /apps/user_oidc/api/v1/provider`` listing.
        Each entry carries ``id``, ``identifier`` and ``settings`` (among them
        ``uniqueUid`` and ``mappingUid``).

        Returns:
            The provider entry, or ``None`` if no provider has that id.

        Raises:
            NextcloudAPIError: If the listing cannot be read, e.g. on a
                user_oidc release without this endpoint.
        """
        response = self._make_request("GET", f"{self.ocs_base}/apps/user_oidc/api/v1/provider")
        for provider in self._parse_ocs(response) or []:
            if isinstance(provider, dict) and provider.get("id") == provider_id:
                return provider
        return None

    def create_user(
        self, username: str, provider_id: int, email: str = "", display_name: str = ""
    ) -> str:
        """Pre-provision a Nextcloud account in user_oidc's backend.

        Uses user_oidc's provisioning API (``POST /apps/user_oidc/api/v1/user``,
        user_oidc 6.1.0 or newer) instead of core ``POST /cloud/users``.  The
        account belongs to the OIDC provider: it has no password (so login
        cannot bypass the identity provider), no welcome email is sent, and the
        user's first OIDC login lands in this same account, because user_oidc
        looks the user up by provider and uid claim value in both cases.

        No-ops if the account already exists, so user_oidc does not copy the
        skeleton files into an existing home again.

        Args:
            username: Value of the uid claim the OIDC provider is mapped to
                (e.g. ``preferred_username``).
            provider_id: Numeric user_oidc provider id
                (``occ user_oidc:provider``).
            email: Optional email address.
            display_name: Optional display name.

        Returns:
            The Nextcloud uid of the account.  It equals ``username`` unless
            the provider is misconfigured: user_oidc does not check
            ``providerId``, and for an unknown id, or with "unique user id"
            on, it creates the account under a sha256 hash instead.

        Raises:
            NextcloudAPIError: On API failure.
        """
        if self.user_exists(username):
            logger.debug("Nextcloud user %s already exists, skipping creation", username)
            return username
        data: dict[str, Any] = {"providerId": provider_id, "userId": username}
        if email:
            data["email"] = email
        if display_name:
            data["displayName"] = display_name
        try:
            response = self._make_request(
                "POST", f"{self.ocs_base}/apps/user_oidc/api/v1/user", data=data
            )
            result = self._parse_ocs(response)
        except NextcloudAPIError as exc:
            raise NextcloudAPIError(
                f"Failed to create user {username}: {exc}",
                ocs_statuscode=exc.ocs_statuscode,
            ) from exc
        user_id = result.get("user_id") if isinstance(result, dict) else None
        uid = str(user_id or username)
        logger.info("Pre-provisioned Nextcloud user %s (uid %s)", username, uid)
        return uid

    def set_user_quota(self, username: str, quota: str) -> None:
        """Set the personal storage quota of *username*.

        Args:
            username: Nextcloud user ID.
            quota: Bytes as a string, or Nextcloud's ``"default"`` (the
                instance default quota) or ``"none"`` (unlimited).

        Raises:
            NextcloudAPIError: If the user does not exist or the call fails.
        """
        response = self._make_request(
            "PUT",
            f"{self.ocs_base}/cloud/users/{_seg(username)}",
            data={"key": "quota", "value": quota},
        )
        self._parse_ocs(response)
        logger.info("Set quota of Nextcloud user %s to %s", username, quota)

    def get_user_storage(self, username: str) -> tuple[int, int]:
        """Return ``(used_bytes, quota_bytes)`` of the user's personal storage.

        See :meth:`storage_of`.

        Raises:
            NextcloudAPIError: If the user does not exist or the call fails.
        """
        return self.storage_of(self.get_user(username) or {})

    @staticmethod
    def storage_of(user: dict) -> tuple[int, int]:
        """Return ``(used_bytes, quota_bytes)`` from a user's details (:meth:`get_user`).

        ``quota_bytes`` is negative when the user has no fixed quota.  Nextcloud
        reports the quota of an account whose storage was never set up as a
        string such as ``"none"``; that also counts as no fixed quota.
        """
        quota = (user.get("quota") if isinstance(user, dict) else None) or {}
        if not isinstance(quota, dict):
            return 0, -3

        def as_int(value: object, default: int) -> int:
            try:
                return int(value)  # ty: ignore[invalid-argument-type]
            except (TypeError, ValueError):
                return default

        return as_int(quota.get("used"), 0), as_int(quota.get("quota"), -3)

    def get_user_backend(self, username: str) -> str | None:
        """Return the user backend that owns *username* (e.g. ``"user_oidc"``).

        Returns ``None`` if the user does not exist.

        Raises:
            NextcloudAPIError: If existence could not be determined.
        """
        try:
            data = self.get_user(username) or {}
        except NextcloudAuthError:
            raise
        except NextcloudAPIError as exc:
            if exc.ocs_statuscode in (404, 998):
                return None
            raise
        backend = data.get("backend") if isinstance(data, dict) else None
        return str(backend) if backend else None

    # ------------------------------------------------------------------
    # Group management
    # ------------------------------------------------------------------

    def group_exists(self, group_id: str) -> bool:
        """Return True if the group exists."""
        try:
            response = self._make_request(
                "GET", f"{self.ocs_base}/cloud/groups/{_seg(group_id)}"
            )
            self._parse_ocs(response)
            return True
        except NextcloudAuthError:
            raise
        except NextcloudAPIError:
            return False

    def create_group(self, group_id: str) -> None:
        """Create a new group.  No-ops if it already exists.

        Args:
            group_id: Unique group identifier.

        Raises:
            NextcloudGroupError: On API failure.
        """
        if self.group_exists(group_id):
            logger.info("Nextcloud group %s already exists", group_id)
            return
        try:
            response = self._make_request(
                "POST",
                f"{self.ocs_base}/cloud/groups",
                data={"groupid": group_id},
            )
            self._parse_ocs(response)
            logger.info("Created Nextcloud group: %s", group_id)
        except NextcloudAPIError as exc:
            raise NextcloudGroupError(
                f"Failed to create group {group_id}: {exc}"
            ) from exc

    def set_group_displayname(self, group_id: str, displayname: str) -> None:
        """Set the display name of *group_id*.

        Raises:
            NextcloudGroupError: On API failure.
        """
        try:
            response = self._make_request(
                "PUT",
                f"{self.ocs_base}/cloud/groups/{_seg(group_id)}",
                data={"key": "displayname", "value": displayname},
            )
            self._parse_ocs(response)
        except NextcloudAPIError as exc:
            raise NextcloudGroupError(
                f"Failed to set the display name of group {group_id}: {exc}"
            ) from exc

    def get_group_displaynames(self, search: str) -> dict[str, str]:
        """Return ``{group_id: display name}`` for the groups whose id contains *search*.

        Raises:
            NextcloudAPIError: If the groups cannot be read; callers that compute
                quotas from the result must not take "could not read" for "none".
        """
        # Paged: Nextcloud answers HTTP 400 to a limit above its maximum (1000 is
        # refused, 500 is not), so read in pages until one comes back short.
        page = 100
        result: dict[str, str] = {}
        offset = 0
        while True:
            response = self._make_request(
                "GET",
                f"{self.ocs_base}/cloud/groups/details",
                params={"search": search, "limit": page, "offset": offset},
            )
            data = self._parse_ocs(response) or {}
            groups = data.get("groups", []) if isinstance(data, dict) else []
            for g in groups:
                if isinstance(g, dict) and g.get("id"):
                    result[str(g["id"])] = str(g.get("displayname") or "")
            if len(groups) < page:
                return result
            offset += page

    def get_user_groups(self, username: str) -> list[str]:
        """Return the groups *username* is a member of.

        Raises:
            NextcloudAPIError: If the user's groups cannot be read.
        """
        response = self._make_request("GET", f"{self.ocs_base}/cloud/users/{_seg(username)}/groups")
        data = self._parse_ocs(response) or {}
        groups = data.get("groups", []) if isinstance(data, dict) else []
        return [str(g) for g in groups]

    def delete_group(self, group_id: str) -> None:
        """Delete a group.  No-ops if it does not exist.

        Args:
            group_id: Group identifier to delete.

        Raises:
            NextcloudGroupError: On API failure.
        """
        if not self.group_exists(group_id):
            logger.warning("Nextcloud group %s does not exist, skipping delete", group_id)
            return
        try:
            response = self._make_request(
                "DELETE", f"{self.ocs_base}/cloud/groups/{_seg(group_id)}"
            )
            self._parse_ocs(response)
            logger.info("Deleted Nextcloud group: %s", group_id)
        except NextcloudAPIError as exc:
            raise NextcloudGroupError(
                f"Failed to delete group {group_id}: {exc}"
            ) from exc

    def list_group_members(self, group_id: str) -> list[str]:
        """Return list of usernames that belong to the group."""
        try:
            response = self._make_request(
                "GET", f"{self.ocs_base}/cloud/groups/{_seg(group_id)}"
            )
            data = self._parse_ocs(response)
            return data.get("users", [])
        except NextcloudAPIError:
            logger.exception("Failed to list members of group %s", group_id)
            return []

    def get_group_members(self, group_id: str) -> list[str]:
        """Return the members of *group_id*, raising when they cannot be read.

        Unlike :meth:`list_group_members`, a failure is not turned into an empty
        list: callers that reset every member's quota must not take "could not
        read" for "no members".

        Raises:
            NextcloudAPIError: If the group cannot be read.
        """
        response = self._make_request("GET", f"{self.ocs_base}/cloud/groups/{_seg(group_id)}")
        data = self._parse_ocs(response) or {}
        users = data.get("users", []) if isinstance(data, dict) else []
        return [str(user) for user in users]

    def add_user_to_group(self, username: str, group_id: str) -> None:
        """Add *username* to *group_id*.

        Raises:
            NextcloudGroupError: On API failure.
        """
        try:
            response = self._make_request(
                "POST",
                f"{self.ocs_base}/cloud/users/{_seg(username)}/groups",
                data={"groupid": group_id},
            )
            self._parse_ocs(response)
            logger.info("Added user %s to group %s", username, group_id)
        except NextcloudAPIError as exc:
            # OCS 102 = "User already in group" — idempotent, not an error
            if exc.ocs_statuscode == 102:
                logger.debug("User %s is already in group %s", username, group_id)
                return
            raise NextcloudGroupError(
                f"Failed to add user {username} to group {group_id}: {exc}"
            ) from exc

    def remove_user_from_group(self, username: str, group_id: str) -> None:
        """Remove *username* from *group_id*.

        Raises:
            NextcloudGroupError: On API failure.
        """
        try:
            response = self._make_request(
                "DELETE",
                f"{self.ocs_base}/cloud/users/{_seg(username)}/groups",
                data={"groupid": group_id},
            )
            self._parse_ocs(response)
            logger.info("Removed user %s from group %s", username, group_id)
        except NextcloudAPIError as exc:
            raise NextcloudGroupError(
                f"Failed to remove user {username} from group {group_id}: {exc}"
            ) from exc

    # ------------------------------------------------------------------
    # Group Folders
    # ------------------------------------------------------------------

    def list_group_folders(self) -> list[dict]:
        """Return all group folders as a list of dicts."""
        try:
            response = self._make_request("GET", self.gf_base)
            data = self._parse_ocs(response)
            if isinstance(data, dict):
                return list(data.values())
            return list(data) if data else []
        except NextcloudAPIError:
            logger.exception("Failed to list group folders")
            return []

    def create_group_folder(self, mount_point: str) -> int:
        """Create a new group folder.

        Args:
            mount_point: The path/name for the folder as seen by users.

        Returns:
            The integer folder ID assigned by Nextcloud.

        Raises:
            NextcloudGroupFolderError: On API failure.
        """
        try:
            response = self._make_request(
                "POST",
                self.gf_base,
                data={"mountpoint": mount_point},
            )
            data = self._parse_ocs(response)
            folder_id = int(data["id"])
            logger.info(
                "Created group folder '%s' with id %d", mount_point, folder_id
            )
            return folder_id
        except (NextcloudAPIError, KeyError, ValueError) as exc:
            raise NextcloudGroupFolderError(
                f"Failed to create group folder '{mount_point}': {exc}"
            ) from exc

    def get_group_folder(self, folder_id: int) -> dict:
        """Return group folder metadata dict.

        Raises:
            NextcloudGroupFolderError: If the folder does not exist or the call fails.
        """
        try:
            response = self._make_request(
                "GET", f"{self.gf_base}/{folder_id}"
            )
            return self._parse_ocs(response)
        except NextcloudAPIError as exc:
            raise NextcloudGroupFolderError(
                f"Failed to get group folder {folder_id}: {exc}"
            ) from exc

    def delete_group_folder(self, folder_id: int) -> None:
        """Delete a group folder.

        Raises:
            NextcloudGroupFolderError: On API failure.
        """
        try:
            response = self._make_request(
                "DELETE",
                f"{self.gf_base}/{folder_id}",
            )
            self._parse_ocs(response)
            logger.info("Deleted group folder %d", folder_id)
        except NextcloudAPIError as exc:
            raise NextcloudGroupFolderError(
                f"Failed to delete group folder {folder_id}: {exc}"
            ) from exc

    def add_group_to_folder(self, folder_id: int, group_id: str) -> None:
        """Grant *group_id* access to *folder_id*.

        Raises:
            NextcloudGroupFolderError: On API failure.
        """
        try:
            response = self._make_request(
                "POST",
                f"{self.gf_base}/{folder_id}/groups",
                data={"group": group_id},
            )
            self._parse_ocs(response)
            logger.info("Granted group %s access to folder %d", group_id, folder_id)
        except NextcloudAPIError as exc:
            raise NextcloudGroupFolderError(
                f"Failed to add group {group_id} to folder {folder_id}: {exc}"
            ) from exc

    def set_group_permissions(
        self, folder_id: int, group_id: str, permissions: int
    ) -> None:
        """Set the permission bitmask for a group on a folder.

        Bitmask: 1=Read, 2=Update, 4=Create, 8=Delete, 16=Share (31=all).
        Use 15 to grant all permissions except resharing.

        Raises:
            NextcloudGroupFolderError: On API failure.
        """
        try:
            response = self._make_request(
                "POST",
                f"{self.gf_base}/{folder_id}/groups/{_seg(group_id)}",
                data={"permissions": permissions},
            )
            self._parse_ocs(response)
            logger.info(
                "Set permissions %d for group %s on folder %d",
                permissions, group_id, folder_id,
            )
        except NextcloudAPIError as exc:
            raise NextcloudGroupFolderError(
                f"Failed to set permissions for group {group_id} on folder {folder_id}: {exc}"
            ) from exc

    def set_folder_quota(self, folder_id: int, quota_bytes: int) -> None:
        """Set the storage quota for a group folder.

        Args:
            folder_id: Nextcloud folder ID.
            quota_bytes: Quota in bytes; use -3 for unlimited.

        Raises:
            NextcloudGroupFolderError: On API failure.
        """
        try:
            response = self._make_request(
                "POST",
                f"{self.gf_base}/{folder_id}/quota",
                data={"quota": quota_bytes},
            )
            self._parse_ocs(response)
            logger.info(
                "Set quota for folder %d to %d bytes", folder_id, quota_bytes
            )
        except NextcloudAPIError as exc:
            raise NextcloudGroupFolderError(
                f"Failed to set quota for folder {folder_id}: {exc}"
            ) from exc

    def get_folder_usage(self, folder_id: int) -> int:
        """Return bytes currently used in a group folder.

        Raises rather than degrading to 0: a transient Nextcloud failure must
        not be indistinguishable from genuinely empty storage, or the caller
        would report 0 usage over the period's real usage.  Callers are
        expected to omit the folder from their report instead.

        Raises:
            NextcloudGroupFolderError: If the folder lookup fails.
            ValueError: If the response carries a non-numeric size.
        """
        folder = self.get_group_folder(folder_id)
        return int(folder.get("size", 0))

    # ------------------------------------------------------------------
    # BaseClient abstract method implementations
    # ------------------------------------------------------------------

    def list_resources(self) -> list[ClientResource]:
        """Return all group folders as ClientResource objects."""
        folders = self.list_group_folders()
        return [
            ClientResource(
                name=folder.get("mount_point", ""),
                backend_id=str(folder.get("id", "")),
                description=folder.get("mount_point", ""),
            )
            for folder in folders
        ]

    def get_resource(self, resource_id: str) -> ClientResource | None:
        """Return a ClientResource for the group folder identified by *resource_id*."""
        try:
            folder = self.get_group_folder(int(resource_id))
            return ClientResource(
                name=folder.get("mount_point", ""),
                backend_id=str(folder.get("id", resource_id)),
                description=folder.get("mount_point", ""),
            )
        except (NextcloudGroupFolderError, ValueError):
            return None

    def create_resource(
        self,
        name: str,
        description: str,
        organization: str,
        parent_name: str | None = None,
    ) -> str:
        """Create a group and a group folder with matching name.

        Returns the new folder ID as a string (used as backend_id).
        """
        self.create_group(name)
        folder_id = self.create_group_folder(name)
        self.add_group_to_folder(folder_id, name)
        return str(folder_id)

    def delete_resource(self, resource_id: str) -> str:
        """Delete the group folder only.

        Group deletion is intentionally omitted here: the folder may have
        admin-attached groups that should not be removed.  The backend
        overrides this method and deletes the owned group explicitly via
        ``_group_id``.
        """
        self.delete_group_folder(int(resource_id))
        return resource_id

    def list_resource_users(self, resource_id: str) -> list[str]:
        """Not used directly — user sync goes through group membership."""
        return []

    def get_resource_limits(self, resource_id: str) -> dict[str, int]:
        """Return the storage quota in GiB for the folder."""
        try:
            folder = self.get_group_folder(int(resource_id))
            quota_bytes = int(folder.get("quota", -3))
            if quota_bytes == -3 or quota_bytes < 0:
                return {"storage": 0}
            return {"storage": int(_bytes_to_gib(quota_bytes))}
        except (NextcloudGroupFolderError, ValueError):
            return {}

    def set_resource_limits(
        self, resource_id: str, limits: dict[str, int]
    ) -> str | None:
        """Update the storage quota for the folder."""
        storage_gb = limits.get("storage", 0)
        self.set_folder_quota(int(resource_id), _gib_to_bytes(storage_gb))
        return None

    def create_association(
        self, username: str, resource_id: str, default_account: str | None = None
    ) -> str:
        """User membership is managed at the backend level via group operations."""
        return ""

    def get_association(
        self, username: str, resource_id: str
    ) -> Association | None:
        """Not used — user sync is group-based."""
        return None

    def delete_association(self, username: str, resource_id: str) -> str:
        """User membership is managed at the backend level via group operations."""
        return ""

    def get_resource_user_limits(
        self, resource_id: str
    ) -> dict[str, dict[str, int]]:
        """Per-user quotas are not used — quota lives on the folder."""
        return {}

    def set_resource_user_limits(
        self, resource_id: str, username: str, limits: dict[str, int]
    ) -> str:
        """Per-user quotas are not used — quota lives on the folder."""
        return ""

    def get_usage_report(
        self, resource_ids: list[str], timezone: str | None = None
    ) -> list:
        """Return usage records for the given folder IDs."""
        records = []
        for resource_id in resource_ids:
            try:
                usage_bytes = self.get_folder_usage(int(resource_id))
                records.append(
                    {
                        "resource_id": resource_id,
                        "storage": _bytes_to_gib(usage_bytes),
                    }
                )
            except Exception:
                logger.exception("Failed to get usage for folder %s", resource_id)
        return records
