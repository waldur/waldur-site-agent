"""Import the access that already exists in Rancher and Keycloak into Waldur.

A one-off migration tool for the rancher-kc-crd plugin, separate from the
agent. The agent only writes role bindings; who holds a role comes from
Waldur through the Keycloak token, so access granted only in Rancher or
Keycloak is not carried by it. Run this once per offering, before the
operator takes over, so Waldur already holds the access the clusters grant
today:

``inventory``
    For every Resource of the offering, reads the Rancher cluster named
    by ``Resource.backend_id``: its projects, each project's role
    template bindings (PRTBs) and the cluster role template bindings
    (CRTBs). User principals are resolved to Keycloak users; group
    principals are expanded to the group's direct members. Writes a JSON
    file to review (and edit) before anything changes.

``apply``
    Maps the inventory onto Waldur: a ResourceProject per Rancher
    project, named like it, and a user role for each binding whose role
    template ``role_map`` (project scope) or ``cluster_role_map``
    (cluster scope) maps back to a Waldur role. Each Rancher project is
    annotated ``waldur/resource_project_uuid=<ResourceProject UUID>``:
    the operator adopts a project only when that annotation names the
    CR's ResourceProject, and creates a second project otherwise.
    Prints the plan; changes Waldur and Rancher only with ``--execute``.

That annotation is the only thing written to Rancher, and nothing is
written to Keycloak; the Rancher token must therefore be allowed to
update the projects (admin, or cluster-owner of each cluster, as the
operator's token is). Credentials come from the
same environment variables the operator uses (``RANCHER_URL``,
``RANCHER_BEARER_TOKEN``, ``KEYCLOAK_URL``, ``KEYCLOAK_REALM``,
``KEYCLOAK_USERNAME``, ``KEYCLOAK_PASSWORD``, ...). The Waldur token is
``WALDUR_API_TOKEN`` or ``--waldur-token``, falling back to the
offering's token from the agent config. It has to be a staff token: the
import lists the offering's resources as provider, records backend IDs
through the provider API and looks users up across organizations,
which neither the agent's offering-manager token nor an organization
owner's token can do.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from string import Template
from typing import Any, NamedTuple

import httpx
import yaml

from waldur_site_agent.common import WALDUR_SITE_AGENT_VERSION, static_token_prefix, structures

logger = logging.getLogger(__name__)

# 2: projects carry their Rancher resource quota.
INVENTORY_VERSION = 2

# Same exclusion as the operator's discovery scan: adopting these would
# put Rancher's own projects under a CR, and deleting that CR deletes them.
SYSTEM_PROJECT_NAMES = frozenset({"Default", "System"})

#: Annotation by which the operator adopts a Rancher project: it takes over
#: a project only when this equals the CR's ``spec.resourceProjectUuid``.
RESOURCE_PROJECT_ANNOTATION = "waldur/resource_project_uuid"

KEYCLOAK_USER_PRINCIPAL = "keycloakoidc_user://"
KEYCLOAK_GROUP_PRINCIPAL = "keycloakoidc_group://"

INACTIVE_RESOURCE_STATES = frozenset({"Terminating", "Terminated"})

WALDUR_PAGE_SIZE = 100
KEYCLOAK_PAGE_SIZE = 100
HTTP_NOT_FOUND = 404
HTTP_UNAUTHORIZED = 401


# ---------------------------------------------------------------------
# Identity: how a Keycloak user is matched to a Waldur user
# ---------------------------------------------------------------------

IDENTITY_SOURCES = ("username", "uuid", "civil_number")
USER_LOOKUPS = ("username", "id", "attribute")
DEFAULT_IDENTITY_TEMPLATE = "${value}"


class IdentitySettings(NamedTuple):
    """How a Keycloak user is matched to a Waldur user."""

    source: str = "username"
    lookup: str = "username"
    attribute: str | None = None
    template: str = DEFAULT_IDENTITY_TEMPLATE
    lowercase: bool = True


LEGACY_USERNAME_IDENTITY = IdentitySettings()
LEGACY_UUID_IDENTITY = IdentitySettings(source="uuid", lookup="id", lowercase=False)


def resolve_identity_settings(backend_settings: dict) -> IdentitySettings:
    """Turn the ``keycloak_*`` identity settings into effective values.

    These are the member-identity settings of the agent's removed sync
    mode. The import still needs them to match the Keycloak users behind
    existing Rancher bindings to Waldur users; they come from the
    offering's ``backend_settings`` (a pre-migration config) or from the
    command line (see :func:`identity_from_args`).

    ``keycloak_use_user_id: true`` is the deprecated spelling of
    ``source=uuid`` + ``lookup=id``. Raises ``ValueError`` on an invalid or
    contradictory combination: a wrong identifier would silently grant
    access to nobody, or to the wrong Keycloak user.
    """
    use_user_id = bool(backend_settings.get("keycloak_use_user_id"))
    source = backend_settings.get("keycloak_user_identity_source")
    lookup = backend_settings.get("keycloak_user_lookup")
    attribute = backend_settings.get("keycloak_lookup_attribute")
    template = backend_settings.get("keycloak_user_identity_template")
    lowercase = backend_settings.get("keycloak_user_identity_lowercase")

    if use_user_id:
        if source not in (None, "uuid") or lookup not in (None, "id"):
            msg = (
                "keycloak_use_user_id is the deprecated form of "
                "keycloak_user_identity_source=uuid + keycloak_user_lookup=id and "
                f"conflicts with keycloak_user_identity_source={source!r} / "
                f"keycloak_user_lookup={lookup!r}; drop keycloak_use_user_id"
            )
            raise ValueError(msg)
        source, lookup = "uuid", "id"

    source = source or "username"
    lookup = lookup or "username"
    if source not in IDENTITY_SOURCES:
        msg = (
            f"keycloak_user_identity_source must be one of {', '.join(IDENTITY_SOURCES)}; "
            f"got {source!r}"
        )
        raise ValueError(msg)
    if lookup not in USER_LOOKUPS:
        msg = f"keycloak_user_lookup must be one of {', '.join(USER_LOOKUPS)}; got {lookup!r}"
        raise ValueError(msg)
    # Keycloak user IDs are UUIDs; only a Waldur UUID seeded from the
    # OIDC sub claim can ever equal one.
    if lookup == "id" and source != "uuid":
        msg = (
            "keycloak_user_lookup=id matches Keycloak user IDs and only works with "
            f"keycloak_user_identity_source=uuid, not {source!r}"
        )
        raise ValueError(msg)
    if lookup == "attribute":
        if not attribute:
            msg = "keycloak_user_lookup=attribute requires keycloak_lookup_attribute"
            raise ValueError(msg)
    elif attribute:
        msg = "keycloak_lookup_attribute is only used with keycloak_user_lookup=attribute"
        raise ValueError(msg)

    template = template if template is not None else DEFAULT_IDENTITY_TEMPLATE
    # string.Template.get_identifiers() is 3.11+; probe instead.
    probe = Template(template)
    if probe.safe_substitute(value="a") == probe.safe_substitute(value="b"):
        msg = f"keycloak_user_identity_template must contain ${{value}}; got {template!r}"
        raise ValueError(msg)

    if lowercase is None:
        # Keycloak stores usernames lowercased and the operator compares
        # the spec string with the stored one: a mixed-case value would be
        # added and removed on every reconcile.
        lowercase = lookup == "username"

    return IdentitySettings(
        source=source,
        lookup=lookup,
        attribute=attribute if lookup == "attribute" else None,
        template=template,
        lowercase=bool(lowercase),
    )


def mask_civil_code(value: str | None) -> str:
    """Mask a civil code for logs: first 4 and last 2 characters (``ee38…00``)."""
    if not value:
        return ""
    if len(value) <= 6:  # noqa: PLR2004
        return "…"
    return f"{value[:4]}…{value[-2:]}"


#: Command-line flag (argparse dest) -> the backend setting it overrides.
_IDENTITY_FLAGS = {
    "identity_source": "keycloak_user_identity_source",
    "user_lookup": "keycloak_user_lookup",
    "lookup_attribute": "keycloak_lookup_attribute",
    "identity_template": "keycloak_user_identity_template",
    "identity_lowercase": "keycloak_user_identity_lowercase",
}


def identity_from_args(args: argparse.Namespace, backend_settings: dict) -> IdentitySettings:
    """Identity settings from the offering, overridden by the command line.

    The agent no longer accepts the ``keycloak_*`` identity settings, so a
    migrated config has none and the flags supply them.
    """
    settings = dict(backend_settings)
    for dest, key in _IDENTITY_FLAGS.items():
        value = getattr(args, dest, None)
        if value is not None:
            settings[key] = value
    return resolve_identity_settings(settings)


# ---------------------------------------------------------------------
# Pure helpers
# ---------------------------------------------------------------------


def reverse_role_map(role_map: dict[str, str]) -> dict[str, str]:
    """Invert a ``role_map``: Rancher role template ID -> Waldur role name.

    When several Waldur roles map to the same template, the first in
    sorted order wins: the binding cannot say which one it came from.
    """
    reverse: dict[str, str] = {}
    for waldur_role in sorted(role_map):
        template = role_map[waldur_role]
        if template in reverse:
            logger.warning(
                "Role template %s is mapped from both %s and %s; importing it as %s",
                template,
                reverse[template],
                waldur_role,
                reverse[template],
            )
            continue
        reverse[template] = waldur_role
    return reverse


def parse_principal(principal: str) -> tuple[str, str]:
    """Split a Rancher principal ID into ``(kind, value)``.

    ``kind`` is ``user`` or ``group`` for Keycloak OIDC principals and
    ``other`` for anything else (local users, other auth providers),
    which cannot be matched to a Keycloak user.
    """
    if principal.startswith(KEYCLOAK_USER_PRINCIPAL):
        return "user", principal[len(KEYCLOAK_USER_PRINCIPAL) :]
    if principal.startswith(KEYCLOAK_GROUP_PRINCIPAL):
        return "group", principal[len(KEYCLOAK_GROUP_PRINCIPAL) :]
    return "other", principal


def reverse_identity_template(
    template: str, identifier: str, ignore_case: bool = False
) -> str | None:
    """Undo ``keycloak_user_identity_template``: ``EE${value}`` + ``ee3800`` -> ``3800``.

    Returns ``None`` when ``identifier`` does not have the template's shape.
    """
    marker = "\x00"
    head, *rest = Template(template).safe_substitute(value=marker).split(marker)
    if not rest:
        return None
    pattern = re.escape(head) + "(?P<v>.+)" + "(?P=v)".join(re.escape(part) for part in rest)
    match = re.fullmatch(pattern, identifier, flags=re.IGNORECASE if ignore_case else 0)
    return match.group("v") if match else None


def keycloak_identifier(kc_user: dict, identity: IdentitySettings) -> tuple[str | None, str]:
    """What the operator would match this Keycloak user on, or ``(None, reason)``."""
    if identity.lookup == "id":
        return kc_user.get("id") or None, "Keycloak user has no id"
    if identity.lookup == "username":
        return kc_user.get("username") or None, "Keycloak user has no username"
    values = (kc_user.get("attributes") or {}).get(identity.attribute or "") or []
    if len(values) != 1:
        return None, f"Keycloak user has {len(values)} values of attribute {identity.attribute}"
    return values[0], ""


def waldur_identity_value(kc_user: dict, identity: IdentitySettings) -> tuple[str | None, str]:
    """The Waldur field value (username, UUID or civil code) a Keycloak user maps back to."""
    ident, reason = keycloak_identifier(kc_user, identity)
    if not ident:
        return None, reason
    value = reverse_identity_template(identity.template, ident, ignore_case=identity.lowercase)
    if value is None:
        return (
            None,
            f"identifier does not match keycloak_user_identity_template {identity.template!r}",
        )
    return value, ""


def parse_cpu_millicores(value: str) -> int | None:
    """Kubernetes CPU quantity -> millicores: ``8000m`` -> 8000, ``2`` / ``0.5`` -> 2000 / 500."""
    text = str(value).strip()
    try:
        if text.endswith("m"):
            return int(text[:-1])
        return round(float(text) * 1000)
    except ValueError:
        return None


def quota_to_limits(quota_limit: dict) -> tuple[dict, list[str]]:
    """A Rancher project's ``resourceQuota.limit`` as ResourceProject ``limits``.

    The inverse of the operator's translation (``cpu`` millicores ->
    ``limitsCpu``, ``memory`` -> ``limitsMemory``, ``storage`` ->
    ``requestsStorage``). Returns the limits and the quota keys that have
    no Waldur equivalent: the operator replaces the whole quota from the
    CR, so those are removed on the first sync.
    """
    limits: dict[str, Any] = {}
    dropped: list[str] = []
    for key, value in (quota_limit or {}).items():
        # The Rancher v3 API tags every nested object with its schema
        # (``"type": "/v3/schemas/resourceQuotaLimit"``); it is not a quota.
        if key == "type" or value in (None, ""):
            continue
        if key == "limitsCpu":
            cpu = parse_cpu_millicores(value)
            if cpu is None:
                dropped.append(key)
            else:
                limits["cpu"] = cpu
        elif key == "limitsMemory":
            limits["memory"] = str(value)
        elif key == "requestsStorage":
            limits["storage"] = str(value)
        else:
            dropped.append(key)
    return limits, sorted(dropped)


def binding_principal(binding: dict) -> str:
    """The principal a PRTB/CRTB grants to: user principal, else group principal."""
    return binding.get("userPrincipalId") or binding.get("groupPrincipalId") or ""


def normalize_uuid(value: str) -> str:
    """Undashed, lowercase UUID."""
    return value.replace("-", "").lower()


def project_matches(project: dict, projects: list[str] | None) -> bool:
    """Whether a Rancher project passes ``--project``: name, full ID or short ID.

    Inventory entries (``rancher_project_id``) and raw Rancher projects
    (``id``) are both accepted.
    """
    if not projects:
        return True
    project_id = project.get("rancher_project_id") or project.get("id") or ""
    short_id = project_id.split(":", 1)[-1]
    return bool({project.get("name"), project_id, short_id} & set(projects))


def resource_matches(
    resource_uuid: str,
    resource_name: str,
    cluster_id: str,
    clusters: list[str] | None,
    resources: list[str] | None,
) -> bool:
    """Whether a Waldur resource passes ``--cluster`` and ``--resource`` (UUID or name)."""
    if clusters and cluster_id not in clusters:
        return False
    if resources:
        wanted = {normalize_uuid(r) for r in resources} | set(resources)
        if not {normalize_uuid(resource_uuid), resource_name} & wanted:
            return False
    return True


def waldur_api_root(url: str) -> str:
    """``https://waldur.example.com`` or ``.../api/`` -> ``https://waldur.example.com/api``."""
    url = url.rstrip("/")
    return url if url.endswith("/api") else f"{url}/api"


# ---------------------------------------------------------------------
# API clients (synchronous, read-mostly)
# ---------------------------------------------------------------------


class RancherApi:
    """Rancher v3 API access.

    Reads, except for :meth:`annotate_project`, which ``apply --execute``
    uses to mark a project for adoption by the operator.
    """

    def __init__(self, url: str, token: str, verify: bool = True) -> None:
        """Client for the Rancher management server at ``url``."""
        self.client = httpx.Client(
            base_url=f"{url.rstrip('/')}/v3",
            headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            verify=verify,
            timeout=60.0,
        )

    def _list(self, path: str, params: dict[str, str]) -> list[dict]:
        items: list[dict] = []
        url: str | None = path
        query: dict[str, str] | None = {**params, "limit": "-1"}
        while url:
            resp = self.client.get(url, params=query)
            resp.raise_for_status()
            body = resp.json()
            items.extend(body.get("data", []))
            url = (body.get("pagination") or {}).get("next")
            query = None  # the next link carries its own query string
        return items

    def projects(self, cluster_id: str) -> list[dict]:
        """All projects of a cluster."""
        return self._list("/projects", {"clusterId": cluster_id})

    def project_bindings(self, project_id: str) -> list[dict]:
        """PRTBs of a project."""
        return self._list("/projectroletemplatebindings", {"projectId": project_id})

    def cluster_bindings(self, cluster_id: str) -> list[dict]:
        """CRTBs of a cluster."""
        return self._list("/clusterroletemplatebindings", {"clusterId": cluster_id})

    def project(self, project_id: str) -> dict:
        """One project, by its ``c-…:p-…`` ID."""
        resp = self.client.get(f"/projects/{project_id}")
        resp.raise_for_status()
        return resp.json()

    def annotate_project(self, project_id: str, key: str, value: str) -> None:
        """Set one annotation on a project, keeping the others.

        Rancher replaces the whole annotation map on update, so the current
        one is read first and sent back with the new key.
        """
        annotations = dict(self.project(project_id).get("annotations") or {})
        annotations[key] = value
        resp = self.client.put(f"/projects/{project_id}", json={"annotations": annotations})
        _raise_with_body(resp)

    def user_principal_ids(self, user_id: str) -> list[str]:
        """Principals linked to a Rancher user (local and external)."""
        resp = self.client.get(f"/users/{user_id}")
        if resp.status_code == HTTP_NOT_FOUND:
            return []
        resp.raise_for_status()
        return resp.json().get("principalIds") or []


class KeycloakApi:
    """Read-only Keycloak admin API access."""

    def __init__(
        self,
        url: str,
        realm: str,
        username: str,
        password: str,
        user_realm: str = "master",
        client_id: str = "admin-cli",
        verify: bool = True,
    ) -> None:
        """Admin client for ``realm``, logging in through ``user_realm``."""
        self.url = url.rstrip("/")
        self.realm = realm
        self.username = username
        self.password = password
        self.user_realm = user_realm
        self.client_id = client_id
        self.client = httpx.Client(verify=verify, timeout=60.0)
        self._token: str | None = None

    def _refresh_token(self) -> None:
        resp = self.client.post(
            f"{self.url}/realms/{self.user_realm}/protocol/openid-connect/token",
            data={
                "grant_type": "password",
                "client_id": self.client_id,
                "username": self.username,
                "password": self.password,
            },
        )
        resp.raise_for_status()
        self._token = resp.json()["access_token"]

    def _get(self, path: str, params: dict[str, str] | None = None) -> httpx.Response:
        if not self._token:
            self._refresh_token()
        url = f"{self.url}/admin/realms/{self.realm}{path}"
        resp = self.client.get(
            url, params=params, headers={"Authorization": f"Bearer {self._token}"}
        )
        if resp.status_code == HTTP_UNAUTHORIZED:
            self._refresh_token()
            resp = self.client.get(
                url, params=params, headers={"Authorization": f"Bearer {self._token}"}
            )
        return resp

    def user(self, user_id: str) -> dict | None:
        """A Keycloak user by ID, or None."""
        resp = self._get(f"/users/{user_id}")
        if resp.status_code == HTTP_NOT_FOUND:
            return None
        resp.raise_for_status()
        return resp.json()

    def groups_named(self, name: str) -> list[dict]:
        """Every group called ``name``, at any depth; a ``/a/b`` name is a full path."""
        if name.startswith("/"):
            resp = self._get(f"/group-by-path/{name.lstrip('/')}")
            if resp.status_code == HTTP_NOT_FOUND:
                return []
            resp.raise_for_status()
            return [resp.json()]
        resp = self._get("/groups", {"search": name, "exact": "true", "max": "-1"})
        resp.raise_for_status()
        found: list[dict] = []

        def walk(groups: list[dict]) -> None:
            for group in groups:
                if group.get("name") == name:
                    found.append(group)
                walk(group.get("subGroups") or [])

        walk(resp.json())
        return found

    def group_members(self, group_id: str) -> list[dict]:
        """Direct members of a group, with attributes, paged."""
        members: list[dict] = []
        first = 0
        while True:
            resp = self._get(
                f"/groups/{group_id}/members",
                {
                    "first": str(first),
                    "max": str(KEYCLOAK_PAGE_SIZE),
                    "briefRepresentation": "false",
                },
            )
            resp.raise_for_status()
            page = resp.json()
            members.extend(page)
            if len(page) < KEYCLOAK_PAGE_SIZE:
                return members
            first += KEYCLOAK_PAGE_SIZE


class WaldurApi:
    """The handful of Waldur endpoints the import needs."""

    def __init__(self, url: str, token: str, verify: bool = True) -> None:
        """Client for the Waldur API at ``url`` (``/api`` is appended if missing)."""
        self.client = httpx.Client(
            base_url=waldur_api_root(url),
            headers={
                "Authorization": f"{static_token_prefix(token)} {token}",
                "Accept": "application/json",
            },
            verify=verify,
            timeout=60.0,
        )

    def _list(self, path: str, params: dict[str, str] | None = None) -> list[dict]:
        items: list[dict] = []
        page = 1
        while True:
            resp = self.client.get(
                path,
                params={**(params or {}), "page": str(page), "page_size": str(WALDUR_PAGE_SIZE)},
            )
            resp.raise_for_status()
            batch = resp.json()
            items.extend(batch)
            if len(batch) < WALDUR_PAGE_SIZE:
                return items
            page += 1

    def resources(self, offering_uuid: str) -> list[dict]:
        """Resources of an offering."""
        return self._list("/marketplace-provider-resources/", {"offering_uuid": offering_uuid})

    def offering_roles(self, offering_uuid: str) -> list[dict]:
        """Roles defined for an offering's resources and resource projects."""
        return self._list("/marketplace-offering-roles/", {"offering_uuid": offering_uuid})

    def resource_projects(self, resource_uuid: str) -> list[dict]:
        """ResourceProjects of a resource."""
        return self._list("/marketplace-resource-projects/", {"resource_uuid": resource_uuid})

    def scope_users(self, scope_path: str, scope_uuid: str) -> list[dict]:
        """User roles held in a resource or resource project."""
        return self._list(f"/{scope_path}/{scope_uuid}/list_users/")

    def user_by_uuid(self, user_uuid: str) -> dict | None:
        """A Waldur user by UUID, or None."""
        resp = self.client.get(f"/users/{normalize_uuid(user_uuid)}/")
        if resp.status_code == HTTP_NOT_FOUND:
            return None
        resp.raise_for_status()
        return resp.json()

    def users(self, params: dict[str, str]) -> list[dict]:
        """Waldur users matching the filter params."""
        return self._list("/users/", params)

    def create_resource_project(
        self, resource_uuid: str, name: str, description: str, limits: dict | None = None
    ) -> dict:
        """Create a ResourceProject."""
        body: dict[str, Any] = {"resource": resource_uuid, "name": name, "description": description}
        if limits:
            body["limits"] = limits
        resp = self.client.post("/marketplace-resource-projects/", json=body)
        _raise_with_body(resp)
        return resp.json()

    def set_resource_project_backend_id(self, rp_uuid: str, backend_id: str) -> None:
        """Record the Rancher project ID on a ResourceProject."""
        resp = self.client.post(
            f"/marketplace-provider-resource-projects/{rp_uuid}/set_backend_id/",
            json={"backend_id": backend_id},
        )
        _raise_with_body(resp)

    def add_user(self, scope_path: str, scope_uuid: str, user_uuid: str, role_uuid: str) -> None:
        """Grant a role in a resource or resource project."""
        resp = self.client.post(
            f"/{scope_path}/{scope_uuid}/add_user/",
            json={"user": user_uuid, "role": role_uuid},
        )
        _raise_with_body(resp)


def _raise_with_body(resp: httpx.Response) -> None:
    if resp.is_error:
        raise httpx.HTTPStatusError(
            f"{resp.request.method} {resp.request.url} -> {resp.status_code}: {resp.text[:500]}",
            request=resp.request,
            response=resp,
        )


# ---------------------------------------------------------------------
# Step 1: inventory
# ---------------------------------------------------------------------


class InventoryCollector:
    """Reads clusters, bindings and the Keycloak users behind them."""

    def __init__(
        self, rancher: RancherApi, keycloak: KeycloakApi, identity: IdentitySettings
    ) -> None:
        """Collect with caches: users and groups recur across bindings."""
        self.rancher = rancher
        self.keycloak = keycloak
        self.identity = identity
        self._users: dict[str, dict] = {}
        self._groups: dict[str, tuple[list[dict], str]] = {}
        self._principals: dict[str, list[str]] = {}

    def _user_record(self, kc_user: dict) -> dict:
        value, reason = waldur_identity_value(kc_user, self.identity)
        record = {
            "keycloak_id": kc_user.get("id"),
            "keycloak_username": kc_user.get("username"),
            "identity_value": value,
        }
        if reason and not value:
            record["error"] = reason
        return record

    def _keycloak_user(self, user_id: str) -> dict:
        if user_id not in self._users:
            kc_user = self.keycloak.user(user_id)
            self._users[user_id] = (
                self._user_record(kc_user)
                if kc_user
                else {"keycloak_id": user_id, "error": "user not found in Keycloak"}
            )
        return self._users[user_id]

    def _group_members(self, name: str) -> tuple[list[dict], str]:
        if name not in self._groups:
            groups = self.keycloak.groups_named(name)
            if not groups:
                self._groups[name] = ([], "group not found in Keycloak")
            elif len(groups) > 1:
                paths = ", ".join(g.get("path", "?") for g in groups)
                self._groups[name] = ([], f"group name is ambiguous in Keycloak: {paths}")
            else:
                members = self.keycloak.group_members(groups[0]["id"])
                self._groups[name] = ([self._user_record(m) for m in members], "")
        return self._groups[name]

    def binding(self, raw: dict) -> dict:
        """One PRTB/CRTB as an inventory entry, with the Keycloak users it grants to."""
        principal = binding_principal(raw)
        if raw.get("userId") and not principal.startswith(KEYCLOAK_USER_PRINCIPAL):
            # Rancher 2.15 records a user binding under the user's local
            # principal (local://u-...) even for a Keycloak user, and older
            # bindings may carry no principal at all. The user's principal
            # list says whether it is a Keycloak user.
            if raw["userId"] not in self._principals:
                self._principals[raw["userId"]] = self.rancher.user_principal_ids(raw["userId"])
            ids = self._principals[raw["userId"]]
            keycloak_ids = [p for p in ids if p.startswith(KEYCLOAK_USER_PRINCIPAL)]
            if keycloak_ids:
                principal = keycloak_ids[0]
            elif not principal:
                principal = f"rancher-user://{raw['userId']}"
        entry: dict[str, Any] = {
            "rancher_binding_id": raw.get("id"),
            "rancher_role": raw.get("roleTemplateId"),
            "principal": principal,
            "users": [],
        }
        kind, value = parse_principal(principal)
        if kind == "user":
            entry["users"] = [self._keycloak_user(value)]
        elif kind == "group":
            entry["users"], error = self._group_members(value)
            if error:
                entry["error"] = error
        else:
            entry["error"] = "principal is not a Keycloak OIDC user or group"
        return entry

    def cluster(self, resource: dict, projects_filter: list[str] | None = None) -> dict:
        """Inventory entry for the cluster behind a Waldur resource.

        With ``projects_filter`` only the matching projects are read, and
        the cluster-scope bindings are left out: they are not part of any
        one project.
        """
        cluster_id = resource["backend_id"]
        projects = self.rancher.projects(cluster_id)
        # Counted over every project: a duplicate outside the filter still
        # makes matching a resource project by name ambiguous.
        name_counts: dict[str, int] = {}
        for project in projects:
            name = project.get("name", "")
            name_counts[name] = name_counts.get(name, 0) + 1
        selected = [p for p in projects if project_matches(p, projects_filter)]
        if projects_filter and not selected:
            logger.warning(
                "No project on cluster %s matches %s", cluster_id, ", ".join(projects_filter)
            )
        project_entries = []
        for project in sorted(selected, key=lambda p: p.get("name", "")):
            name = project.get("name", "")
            annotations = project.get("annotations") or {}
            project_entries.append(
                {
                    "rancher_project_id": project["id"],
                    "name": name,
                    "description": project.get("description") or "",
                    "system": name in SYSTEM_PROJECT_NAMES,
                    "duplicate_name": name_counts[name] > 1,
                    "waldur_managed": annotations.get("waldur/managed") == "true",
                    "resource_quota": (project.get("resourceQuota") or {}).get("limit") or {},
                    "bindings": [
                        self.binding(b) for b in self.rancher.project_bindings(project["id"])
                    ],
                }
            )
        return {
            "cluster_id": cluster_id,
            "resource_uuid": normalize_uuid(resource["uuid"]),
            "resource_name": resource.get("name", ""),
            "projects": project_entries,
            "cluster_bindings": []
            if projects_filter
            else [self.binding(b) for b in self.rancher.cluster_bindings(cluster_id)],
        }


def select_resources(
    resources: list[dict],
    clusters: list[str] | None = None,
    resource_filters: list[str] | None = None,
) -> list[dict]:
    """Resources to import: active, with a cluster ID, one per cluster."""
    selected: list[dict] = []
    seen: dict[str, str] = {}
    for resource in resources:
        cluster_id = resource.get("backend_id") or ""
        if resource.get("state") in INACTIVE_RESOURCE_STATES:
            continue
        if not cluster_id:
            logger.warning("Resource %s has no backend_id; skipping", resource.get("name"))
            continue
        if not resource_matches(
            resource.get("uuid", ""),
            resource.get("name", ""),
            cluster_id,
            clusters,
            resource_filters,
        ):
            continue
        if cluster_id in seen:
            logger.warning(
                "Resources %s and %s both point at cluster %s; skipping the second",
                seen[cluster_id],
                resource.get("name"),
                cluster_id,
            )
            continue
        seen[cluster_id] = resource.get("name", "")
        selected.append(resource)
    return selected


# ---------------------------------------------------------------------
# Step 2: plan and apply
# ---------------------------------------------------------------------

SCOPE_PATHS = {
    "resource_project": "marketplace-resource-projects",
    "resource": "marketplace-resources",
}


class Importer:
    """Turns an inventory into ResourceProjects and user roles in Waldur."""

    def __init__(
        self,
        waldur: WaldurApi,
        offering_uuid: str,
        role_map: dict[str, str],
        cluster_role_map: dict[str, str],
        identity: IdentitySettings,
        execute: bool = False,
        include_system: bool = False,
        rancher: RancherApi | None = None,
    ) -> None:
        """Resolve the offering's role UUIDs up front.

        ``rancher`` reads and sets the adoption annotation on each project;
        without it the annotation is left alone.
        """
        self.waldur = waldur
        self.rancher = rancher
        self.identity = identity
        self.execute = execute
        self.include_system = include_system
        self.project_roles = reverse_role_map(role_map)
        self.cluster_roles = reverse_role_map(cluster_role_map)
        self.role_uuids = self._role_uuids(offering_uuid)
        self._waldur_users: dict[str, tuple[dict | None, str]] = {}
        self.actions: list[dict] = []

    def _role_uuids(self, offering_uuid: str) -> dict[tuple[str, str], str]:
        """``(content_type, role name) -> role UUID`` for the offering's roles.

        Role names are only unique per offering, so ``add_user`` gets the
        UUID: by name it can resolve to another offering's role.
        """
        return {
            (role.get("content_type") or "", role["name"]): role["uuid"]
            for role in self.waldur.offering_roles(offering_uuid)
        }

    def _record(self, **action: Any) -> dict:  # noqa: ANN401
        self.actions.append(action)
        return action

    def display_user(self, user: dict) -> str:
        """How an inventory user is shown; civil codes are masked."""
        name = user.get("keycloak_username") or user.get("keycloak_id") or "?"
        return mask_civil_code(name) if self.identity.source == "civil_number" else name

    def resolve_user(self, value: str) -> tuple[dict | None, str]:
        """Find the Waldur user a Keycloak user maps back to."""
        if value in self._waldur_users:
            return self._waldur_users[value]
        source = self.identity.source
        candidates: list[dict]
        if source == "uuid":
            found = self.waldur.user_by_uuid(value)
            candidates = [found] if found else []
        elif source == "username":
            candidates = self.waldur.users({"username": value})
            if not candidates and self.identity.lowercase:
                # The identifier was lowercased on the way out; the
                # Waldur username may not be.
                candidates = [
                    u
                    for u in self.waldur.users({"query": value})
                    if (u.get("username") or "").lower() == value.lower()
                ]
        else:
            candidates = [
                u
                for u in self.waldur.users({"query": value})
                if (u.get("civil_number") or "").lower() == value.lower()
            ]
        # Deactivated accounts are dropped before counting: an old account
        # sharing the identifier must not block the current one.
        active = [u for u in candidates if u.get("is_active", True)]
        if not candidates:
            result: tuple[dict | None, str] = (None, f"no Waldur user with this {source}")
        elif not active:
            result = (None, "Waldur user is deactivated")
        elif len(active) > 1:
            result = (None, f"{len(active)} active Waldur users share this {source}")
        else:
            result = (active[0], "")
        self._waldur_users[value] = result
        return result

    def _grants(
        self, bindings: list[dict], reverse_map: dict[str, str], content_type: str, where: str
    ) -> dict[tuple[str, str], dict]:
        """Waldur ``(user UUID, role name)`` grants the bindings translate to."""
        grants: dict[tuple[str, str], dict] = {}
        for binding in bindings:
            rancher_role = binding.get("rancher_role") or ""
            waldur_role = reverse_map.get(rancher_role)
            base = {"where": where, "rancher_role": rancher_role, "principal": binding["principal"]}
            if binding.get("error"):
                self._record(op="skip", reason=binding["error"], **base)
                continue
            if not waldur_role:
                self._record(op="skip", reason="role template not in the role map", **base)
                continue
            if (content_type, waldur_role) not in self.role_uuids:
                self._record(
                    op="skip",
                    reason=f"offering has no {content_type} role {waldur_role!r}",
                    **base,
                )
                continue
            for user in binding["users"]:
                who = {**base, "user": self.display_user(user), "waldur_role": waldur_role}
                if user.get("error") or not user.get("identity_value"):
                    self._record(op="skip", reason=user.get("error", "no identifier"), **who)
                    continue
                waldur_user, reason = self.resolve_user(user["identity_value"])
                if not waldur_user:
                    self._record(op="skip", reason=reason, **who)
                    continue
                key = (normalize_uuid(waldur_user["uuid"]), waldur_role)
                grants.setdefault(key, {**who, "user": waldur_user.get("username", who["user"])})
        return grants

    def _apply_grants(
        self,
        grants: dict[tuple[str, str], dict],
        content_type: str,
        scope_uuid: str | None,
    ) -> None:
        scope_path = SCOPE_PATHS[content_type]
        # Compared by role UUID: a Resource's list_users also returns the
        # roles held in its ResourceProjects, and an offering may use one
        # role name at both scopes.
        existing: set[tuple[str, str]] = set()
        if scope_uuid:
            existing = {
                (normalize_uuid(u["user_uuid"]), normalize_uuid(u.get("role_uuid") or ""))
                for u in self.waldur.scope_users(scope_path, scope_uuid)
            }
        for (user_uuid, waldur_role), info in sorted(grants.items(), key=lambda kv: kv[1]["user"]):
            if self.execute and not scope_uuid:
                self._record(op="skip", reason="resource project was not created", **info)
                continue
            role_uuid = self.role_uuids[(content_type, waldur_role)]
            if (user_uuid, normalize_uuid(role_uuid)) in existing:
                self._record(op="exists", **info)
                continue
            action = self._record(op="add_user", **info)
            if not self.execute or not scope_uuid:
                continue
            try:
                self.waldur.add_user(scope_path, scope_uuid, user_uuid, role_uuid)
                action["done"] = True
            except httpx.HTTPError as exc:
                action["error"] = str(exc)

    def import_cluster(self, cluster: dict, projects_filter: list[str] | None = None) -> None:
        """Plan (and with execute, apply) one inventory cluster.

        With ``projects_filter`` only the matching projects are imported,
        and the cluster-scope grants are left out.
        """
        resource_uuid = cluster["resource_uuid"]
        label = f"{cluster['resource_name']} ({cluster['cluster_id']})"
        rps = self.waldur.resource_projects(resource_uuid)
        by_name = {rp["name"]: rp for rp in rps}
        by_backend_id = {rp["backend_id"]: rp for rp in rps if rp.get("backend_id")}
        for project in cluster["projects"]:
            if not project_matches(project, projects_filter):
                continue
            where = f"{label} / {project['name']}"
            if project["system"] and not self.include_system:
                self._record(op="skip", where=where, reason="Rancher system project")
                continue
            if project["duplicate_name"]:
                self._record(
                    op="skip",
                    where=where,
                    reason="several Rancher projects share this name, so a resource "
                    "project of that name could stand for any of them -- rename them first",
                )
                continue
            rp = by_backend_id.get(project["rancher_project_id"]) or by_name.get(project["name"])
            if rp and rp["name"] != project["name"]:
                # A second ResourceProject would put two CRs on one Rancher
                # project.
                self._record(
                    op="skip",
                    where=where,
                    reason=f"already linked to resource project {rp['name']!r}; "
                    "rename one of them so the names match",
                )
                continue
            annotated, conflict = self._adoption_annotation(project, rp, where)
            if conflict:
                continue
            limits, dropped = quota_to_limits(project.get("resource_quota") or {})
            if dropped:
                self._record(
                    op="warn",
                    where=where,
                    reason=f"quota {', '.join(dropped)} has no Waldur limit; "
                    "the operator removes it on the first sync",
                )
            if rp:
                existing_uuid = normalize_uuid(rp["uuid"])
                rp_uuid: str | None = existing_uuid
                self._record(op="exists", where=where, what="resource project")
                if limits and not rp.get("limits"):
                    self._record(
                        op="warn",
                        where=where,
                        reason="the resource project has no limits, so the operator "
                        "clears this project's Rancher quota on the first sync",
                    )
                if not rp.get("backend_id"):
                    self._record_backend_id(existing_uuid, project, where)
            else:
                rp_uuid = self._create_project(resource_uuid, project, limits, where)
            if self.rancher is not None and not annotated:
                self._annotate(project, rp_uuid, where)
            grants = self._grants(
                project["bindings"], self.project_roles, "resource_project", where
            )
            self._apply_grants(grants, "resource_project", rp_uuid)

        if self.cluster_roles and not projects_filter:
            grants = self._grants(
                cluster["cluster_bindings"], self.cluster_roles, "resource", f"{label} / cluster"
            )
            self._apply_grants(grants, "resource", resource_uuid)

    def _adoption_annotation(
        self, project: dict, rp: dict | None, where: str
    ) -> tuple[bool, bool]:
        """Check the project's adoption annotation: ``(already set, conflict)``.

        The operator adopts a Rancher project only when its
        ``waldur/resource_project_uuid`` annotation names the CR's
        ResourceProject; otherwise it creates a second project. A project
        that already names another ResourceProject belongs to that one, so
        it is skipped, grants included. The live project is read, not the
        inventory, as another import may have marked it since.
        """
        if self.rancher is None:
            return False, False
        try:
            live = self.rancher.project(project["rancher_project_id"])
        except httpx.HTTPError as exc:
            self._record(
                op="skip", where=where, reason="cannot read the Rancher project", error=str(exc)
            )
            return False, True
        current = (live.get("annotations") or {}).get(RESOURCE_PROJECT_ANNOTATION)
        if not current:
            return False, False
        expected = normalize_uuid(rp["uuid"]) if rp else None
        if normalize_uuid(current) == expected:
            self._record(op="exists", where=where, what=f"annotation {RESOURCE_PROJECT_ANNOTATION}")
            return True, False
        self._record(
            op="skip",
            where=where,
            reason=f"the Rancher project is already marked for resource project {current} "
            f"({RESOURCE_PROJECT_ANNOTATION}); "
            + ("it is not this one" if rp else "none of that name exists here"),
        )
        return False, True

    def _annotate(self, project: dict, rp_uuid: str | None, where: str) -> None:
        """Mark the Rancher project for adoption by the ResourceProject's CR."""
        action = self._record(
            op="annotate",
            where=where,
            what=f"{RESOURCE_PROJECT_ANNOTATION}="
            + (rp_uuid or "<uuid of the new resource project>"),
        )
        if not self.execute:
            return
        if rp_uuid is None:
            action["error"] = "resource project was not created"
            return
        try:
            self.rancher.annotate_project(  # ty: ignore[missing-union-attribute]
                project["rancher_project_id"], RESOURCE_PROJECT_ANNOTATION, rp_uuid
            )
            action["done"] = True
        except httpx.HTTPError as exc:
            action["error"] = str(exc)

    def _create_project(
        self, resource_uuid: str, project: dict, limits: dict, where: str
    ) -> str | None:
        what = "resource project"
        if limits:
            what += " with limits " + ", ".join(f"{k}={v}" for k, v in sorted(limits.items()))
        action = self._record(op="create_project", where=where, what=what)
        if not self.execute:
            return None
        try:
            rp = self.waldur.create_resource_project(
                resource_uuid, project["name"], project["description"], limits
            )
        except httpx.HTTPError as exc:
            action["error"] = str(exc)
            return None
        rp_uuid = normalize_uuid(rp["uuid"])
        action["done"] = True
        self._record_backend_id(rp_uuid, project, where)
        return rp_uuid

    def _record_backend_id(self, rp_uuid: str, project: dict, where: str) -> None:
        """Store the Rancher project ID as the ResourceProject's backend_id."""
        action = self._record(
            op="set_backend_id", where=where, what=f"backend_id {project['rancher_project_id']}"
        )
        if not self.execute:
            return
        try:
            self.waldur.set_resource_project_backend_id(rp_uuid, project["rancher_project_id"])
            action["done"] = True
        except httpx.HTTPError as exc:
            action["error"] = str(exc)


# ---------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------


def _matches(entry: dict, offering: str | None) -> bool:
    if not offering:
        return True
    return offering in (entry.get("name"), entry.get("waldur_offering_uuid")) or normalize_uuid(
        offering
    ) == normalize_uuid(entry.get("waldur_offering_uuid") or "")


def _from_waldur(entry: dict, config: dict) -> dict:
    """An offering with ``configuration_source: waldur``, read from Waldur by the agent's loader.

    The file holds only how to reach Waldur and secrets; roles and settings come
    from Waldur, as they do for the agent itself.
    """
    root = structures.RootConfiguration(
        offerings=[entry], global_proxy=config.get("global_proxy") or ""
    )
    try:
        loaded = root.to_agent_configuration(
            user_agent=f"waldur-site-agent-rancher-kc-crd-import/{WALDUR_SITE_AGENT_VERSION}"
        )
    except ValueError as exc:  # ConfigurationSourceError, or the offering does not validate
        raise SystemExit(str(exc)) from exc
    return loaded.offerings[0].model_dump(mode="json")


def load_offering(config_path: str, offering: str | None) -> dict:
    """The agent config's offering entry, by name or UUID (or the only one).

    A local offering is used as written. One with ``configuration_source: waldur``
    is read from Waldur first, so its backends are known.
    """
    with Path(config_path).open() as f:
        config = yaml.safe_load(f) or {}
    entries = []
    for entry in config.get("offerings") or []:
        if entry.get("configuration_source") == "waldur":
            if not _matches(entry, offering) and entry.get("name"):
                continue  # named locally, and not the one asked for: no need to ask Waldur
            entry = _from_waldur(entry, config)
        entries.append(entry)
    offerings = [
        o
        for o in entries
        if (o.get("backend_type") == "rancher-kc-crd")
        or (o.get("membership_sync_backend") == "rancher-kc-crd")
    ]
    offerings = [o for o in offerings if _matches(o, offering)]
    if len(offerings) != 1:
        msg = (
            f"{len(offerings)} rancher-kc-crd offerings match in {config_path}; "
            "pick one with --offering"
        )
        raise SystemExit(msg)
    return offerings[0]


def _env_flag(name: str) -> bool:
    return os.environ.get(name, "true").lower() == "true"


def _require_env(*names: str) -> dict[str, str]:
    missing = [n for n in names if not os.environ.get(n)]
    if missing:
        raise SystemExit(f"Missing environment variable(s): {', '.join(missing)}")
    return {n: os.environ[n] for n in names}


def _waldur_client(offering: dict, token: str | None) -> WaldurApi:
    settings = offering.get("backend_settings") or {}
    url = settings.get("waldur_api_url") or offering["waldur_api_url"]
    token = (
        token
        or os.environ.get("WALDUR_API_TOKEN")
        or settings.get("waldur_api_token")
        or offering.get("waldur_api_token")
    )
    if not token:
        msg = "No Waldur token: pass --waldur-token or set WALDUR_API_TOKEN"
        raise SystemExit(msg)
    verify = settings.get("waldur_verify_ssl", offering.get("verify_ssl", True))
    return WaldurApi(url, token, verify=bool(verify))


def _out(line: str = "") -> None:
    sys.stdout.write(line + "\n")


def cmd_inventory(args: argparse.Namespace) -> int:
    """Step 1: read clusters, bindings and Keycloak users into a JSON file."""
    offering = load_offering(args.config, args.offering)
    identity = identity_from_args(args, offering.get("backend_settings") or {})
    waldur = _waldur_client(offering, args.waldur_token)
    rancher_env = _require_env("RANCHER_URL", "RANCHER_BEARER_TOKEN")
    kc_env = _require_env(
        "KEYCLOAK_URL", "KEYCLOAK_REALM", "KEYCLOAK_USERNAME", "KEYCLOAK_PASSWORD"
    )
    collector = InventoryCollector(
        RancherApi(
            rancher_env["RANCHER_URL"],
            rancher_env["RANCHER_BEARER_TOKEN"],
            verify=_env_flag("RANCHER_VERIFY_SSL"),
        ),
        KeycloakApi(
            kc_env["KEYCLOAK_URL"],
            kc_env["KEYCLOAK_REALM"],
            kc_env["KEYCLOAK_USERNAME"],
            kc_env["KEYCLOAK_PASSWORD"],
            user_realm=os.environ.get("KEYCLOAK_USER_REALM", "master"),
            client_id=os.environ.get("KEYCLOAK_CLIENT_ID", "admin-cli"),
            verify=_env_flag("KEYCLOAK_VERIFY_SSL"),
        ),
        identity,
    )
    offering_uuid = normalize_uuid(offering["waldur_offering_uuid"])
    all_resources = waldur.resources(offering_uuid)
    resources = select_resources(all_resources, args.cluster, args.resource)
    if not resources:
        available = ", ".join(
            f"{r.get('backend_id')} ({r.get('name')})" for r in select_resources(all_resources)
        )
        msg = f"No resource of the offering matches the filters. Available: {available or 'none'}"
        raise SystemExit(msg)
    clusters = []
    for resource in resources:
        _out(f"Reading cluster {resource['backend_id']} ({resource.get('name')})")
        clusters.append(collector.cluster(resource, args.project))
    inventory = {
        "version": INVENTORY_VERSION,
        "generated": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "offering_uuid": offering_uuid,
        "identity_source": identity.source,
        "clusters": clusters,
    }
    output = Path(args.output)
    # The inventory names users and, in civil_number mode, holds civil codes.
    output.touch(mode=0o600, exist_ok=True)
    output.chmod(0o600)
    output.write_text(json.dumps(inventory, indent=2) + "\n")
    projects = sum(len(c["projects"]) for c in clusters)
    bindings = sum(len(p["bindings"]) for c in clusters for p in c["projects"])
    bindings += sum(len(c["cluster_bindings"]) for c in clusters)
    _out(
        f"Wrote {output}: {len(clusters)} cluster(s), {projects} project(s), {bindings} binding(s)"
    )
    return 0


def print_plan(actions: list[dict], execute: bool) -> None:
    """Print actions grouped by project, then a summary."""
    labels = {
        "create_project": "created" if execute else "create",
        "add_user": "granted" if execute else "grant",
        "set_backend_id": "recorded" if execute else "record",
        "annotate": "marked" if execute else "mark",
        "exists": "exists",
        "skip": "skip",
        "warn": "WARN",
    }
    current = None
    for action in actions:
        if action["where"] != current:
            current = action["where"]
            _out(f"\n{current}")
        label = labels[action["op"]]
        if action.get("error"):
            label = "FAILED"
        detail = action.get("what") or ""
        if action.get("user"):
            detail = f"{action['user']} as {action['waldur_role']}"
        elif action.get("rancher_role"):
            detail = f"{action['principal']} ({action['rancher_role']})"
        line = f"  {label:8} {detail}"
        if action.get("reason"):
            line += f" -- {action['reason']}"
        if action.get("error"):
            line += f" -- {action['error']}"
        _out(line)

    counts: dict[str, int] = {}
    for action in actions:
        key = "failed" if action.get("error") else action["op"]
        counts[key] = counts.get(key, 0) + 1
    summary = ", ".join(f"{k}: {v}" for k, v in sorted(counts.items()))
    _out(f"\nSummary: {summary}")
    if not execute:
        _out("Dry run: nothing was changed. Re-run with --execute to apply.")


def cmd_apply(args: argparse.Namespace) -> int:
    """Step 2: create ResourceProjects and user roles in Waldur from an inventory."""
    offering = load_offering(args.config, args.offering)
    settings = offering.get("backend_settings") or {}
    identity = identity_from_args(args, settings)
    inventory = json.loads(Path(args.inventory).read_text())
    if inventory.get("version") != INVENTORY_VERSION:
        raise SystemExit(f"Unsupported inventory version {inventory.get('version')}")
    offering_uuid = normalize_uuid(offering["waldur_offering_uuid"])
    if inventory.get("offering_uuid") != offering_uuid:
        msg = f"Inventory is for offering {inventory.get('offering_uuid')}, not {offering_uuid}"
        raise SystemExit(msg)
    if inventory.get("identity_source") != identity.source:
        msg = (
            f"Inventory was collected with identity source {inventory.get('identity_source')!r}"
            f" but the config now says {identity.source!r}; re-run inventory"
        )
        raise SystemExit(msg)
    rancher_env = _require_env("RANCHER_URL", "RANCHER_BEARER_TOKEN")
    importer = Importer(
        _waldur_client(offering, args.waldur_token),
        offering_uuid,
        settings.get("role_map") or {},
        settings.get("cluster_role_map") or {},
        identity,
        execute=args.execute,
        include_system=args.include_system,
        rancher=RancherApi(
            rancher_env["RANCHER_URL"],
            rancher_env["RANCHER_BEARER_TOKEN"],
            verify=_env_flag("RANCHER_VERIFY_SSL"),
        ),
    )
    for cluster in inventory["clusters"]:
        if not resource_matches(
            cluster["resource_uuid"],
            cluster["resource_name"],
            cluster["cluster_id"],
            args.cluster,
            args.resource,
        ):
            continue
        importer.import_cluster(cluster, args.project)
    if not importer.actions:
        _out("Nothing in the inventory matches the filters.")
        return 0
    print_plan(importer.actions, args.execute)
    if args.report:
        Path(args.report).write_text(json.dumps(importer.actions, indent=2) + "\n")
    return 1 if any(a.get("error") for a in importer.actions) else 0


def build_parser() -> argparse.ArgumentParser:
    """Command-line interface."""
    parser = argparse.ArgumentParser(
        prog="waldur-rancher-kc-crd-import",
        description="Import existing Rancher project and cluster access into Waldur.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    def common(p: argparse.ArgumentParser) -> None:
        p.add_argument("-c", "--config", required=True, help="site-agent config file")
        p.add_argument("--offering", help="offering name or UUID, if the config has several")
        p.add_argument(
            "--cluster",
            action="append",
            help="only this Rancher cluster ID (repeatable)",
        )
        p.add_argument(
            "--resource",
            action="append",
            help="only this Waldur resource, by UUID or name (repeatable)",
        )
        p.add_argument(
            "--project",
            action="append",
            help="only this Rancher project, by name or ID (repeatable); "
            "skips cluster-scope bindings",
        )
        p.add_argument("--waldur-token", help="Waldur staff API token (default: WALDUR_API_TOKEN)")
        ident = p.add_argument_group(
            "identity",
            "how a Keycloak user is matched to a Waldur user; default: the offering's "
            "keycloak_* settings, else the Keycloak username is the Waldur username",
        )
        ident.add_argument("--identity-source", choices=IDENTITY_SOURCES)
        ident.add_argument("--user-lookup", choices=USER_LOOKUPS)
        ident.add_argument(
            "--lookup-attribute", help="Keycloak user attribute (--user-lookup attribute)"
        )
        ident.add_argument("--identity-template", help="e.g. 'EE${value}' (default '${value}')")
        ident.add_argument(
            "--identity-lowercase",
            action=argparse.BooleanOptionalAction,
            default=None,
            help="lowercase the identifier (default: only for username lookup)",
        )

    inv = sub.add_parser("inventory", help="read clusters, bindings and Keycloak users")
    common(inv)
    inv.add_argument("-o", "--output", default="rancher-access-inventory.json")
    inv.set_defaults(func=cmd_inventory)

    apply = sub.add_parser("apply", help="create resource projects and roles in Waldur")
    common(apply)
    apply.add_argument("-i", "--inventory", default="rancher-access-inventory.json")
    apply.add_argument("--execute", action="store_true", help="change Waldur (default: dry run)")
    apply.add_argument(
        "--include-system",
        action="store_true",
        help="also import the Default and System projects (the operator would then own them)",
    )
    apply.add_argument("--report", help="write the actions taken as JSON to this file")
    apply.set_defaults(func=cmd_apply)
    return parser


def main(argv: list[str] | None = None) -> int:
    """Entry point for ``waldur-rancher-kc-crd-import``."""
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
