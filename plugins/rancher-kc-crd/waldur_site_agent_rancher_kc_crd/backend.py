"""Backend that drives Rancher via ManagedRancherProject CRDs.

Membership-sync only. Plugged into the existing site-agent
membership-sync loop via the ``waldur_site_agent.backends`` entry point.

The agent keeps the Rancher side: one CR per ResourceProject with its
quotas and one role binding per mapped role. Who holds a role is never
written anywhere: a Keycloak protocol mapper asks Waldur at login and
writes the matching group names into the user's token.
"""

import logging
import uuid as uuid_lib
from typing import Any, ClassVar

from kubernetes import client as k8s
from waldur_api_client.api.marketplace_provider_resource_projects import (
    marketplace_provider_resource_projects_list,
    marketplace_provider_resource_projects_set_state_erred,
    marketplace_provider_resource_projects_set_state_ok,
)
from waldur_api_client.client import AuthenticatedClient
from waldur_api_client.models.resource import Resource as WaldurResource
from waldur_api_client.models.resource_project import ResourceProject
from waldur_api_client.models.resource_project_error_message_request import (
    ResourceProjectErrorMessageRequest,
)

from waldur_site_agent.backend import backends
from waldur_site_agent.backend.exceptions import BackendError
from waldur_site_agent.backend.structures import BackendResourceInfo
from waldur_site_agent.common import static_token_prefix

from .crd_client import CrdClient
from .schemas import check_removed_settings
from .status_reader import build_backend_metadata, is_terminal_failure
from .translator import build_cr_spec, cr_name

# CR phase strings from operator 0.3.0+ (status.phase enum).
_CR_PHASE_READY = "Ready"
_CR_PHASE_ERROR = "Error"

# Waldur ResourceProject FSM string labels (from
# marketplace_mastermind/marketplace/models.py:ResourceStates). The SDK
# returns these as the human-readable display value, not the integer.
_RP_STATES_PROGRESSING = frozenset({"Creating", "Updating", "Erred"})

logger = logging.getLogger(__name__)


class RancherKcCrdBackend(backends.BaseBackend):
    """Site-agent backend that writes ManagedRancherProject CRs.

    The loop is: every membership-sync cycle, the orchestrator calls
    ``pull_resource(waldur_resource)``. We translate that resource +
    its ResourceProjects into one CR per ResourceProject, apply them
    server-side, then read ``status.phase`` back to drive the
    ResourceProject state in Waldur.

    ``add_user`` / ``remove_user`` are no-ops: the CR does not depend on
    who holds a role, and a grant reaches Rancher through the user's
    next token.
    """

    # Membership sync only: the cluster and its projects are provisioned
    # outside the agent, and the operator owns usage.
    supported_roles: ClassVar[tuple[backends.BackendRole, ...]] = (
        backends.BackendRole.MEMBERSHIP_SYNC,
    )
    #: Tells the common processor's membership-sync loop to skip
    #: diffing this backend's reported members against the flat
    #: Waldur Project team: the backend reports no members at all.
    skip_resource_team_diff = True

    def __init__(
        self,
        backend_settings: dict,
        backend_components: dict[str, dict],
    ) -> None:
        """Initialize the K8s CRD client.

        Each Waldur Resource is 1:1 with a Rancher downstream cluster
        and the translator reads ``resource.backend_id`` as the
        cluster ID at CR-build time. There is no offering-level
        ``cluster_id`` setting -- the per-resource source is the only
        path.

        Raises ``ValueError`` for a configuration written for the removed
        sync mode (see :func:`schemas.check_removed_settings`).
        """
        check_removed_settings(backend_settings)
        super().__init__(backend_settings, backend_components)
        self.backend_type = "rancher-kc-crd"

        self.namespace: str = backend_settings.get("namespace", "waldur-system")
        self.role_map: dict[str, str] = backend_settings.get("role_map", {})

        self.crd = CrdClient(
            namespace=self.namespace,
            kubeconfig_path=backend_settings.get("kubeconfig_path"),
            context=backend_settings.get("context"),
        )

        # Waldur SDK client for fetching ResourceProjects. This duplicates
        # the offering's top-level waldur_api_url/token on purpose: backends
        # don't get handed the framework's own Waldur client, and this
        # plugin is the exception that actually needs to read Waldur
        # directly, so it builds its own client from its own settings.
        # Optional: when not configured, pull_resource is a no-op.
        api_url = backend_settings.get("waldur_api_url")
        api_token = backend_settings.get("waldur_api_token")
        self.waldur_client: AuthenticatedClient | None = None
        if api_url and api_token:
            self.waldur_client = AuthenticatedClient(
                base_url=api_url.rstrip("/").removesuffix("/api"),
                token=api_token,
                prefix=static_token_prefix(api_token),
                verify_ssl=backend_settings.get("waldur_verify_ssl", True),
            )

        logger.info(
            "rancher-kc-crd backend initialized: namespace=%s role_map_keys=%s "
            "cluster_role_map_keys=%s waldur_client=%s "
            "(cluster_id comes from each resource's backend_id)",
            self.namespace,
            sorted(self.role_map),
            sorted(backend_settings.get("cluster_role_map") or {}),
            "configured" if self.waldur_client else "not configured",
        )

    # ------------------------------------------------------------------
    # Connectivity
    # ------------------------------------------------------------------

    def ping(self, raise_exception: bool = False) -> bool:
        """Hit the API server to confirm kubeconfig + RBAC are good."""
        try:
            k8s.VersionApi().get_code()
        except Exception as exc:
            logger.warning("rancher-kc-crd ping failed: %s", exc)
            if raise_exception:
                raise BackendError(str(exc)) from exc
            return False
        return True

    def diagnostics(self) -> bool:
        """Return True if the backend can reach the K8s API server."""
        return self.ping()

    def list_components(self) -> list[str]:
        """Return component names — quotas are per-RP, no offering-level components."""
        return []

    # Stubs for BaseBackend's abstract methods that this plugin doesn't
    # use (membership-only mode — order processing happens elsewhere).

    def _get_usage_report(self, resource_backend_ids: list[str]) -> dict:  # noqa: ARG002
        """No usage reporting — the operator owns the cluster."""
        return {}

    def _collect_resource_limits(
        self,
        waldur_resource: WaldurResource,  # noqa: ARG002
    ) -> tuple[dict[str, int], dict[str, int]]:
        """No order-level limit collection in membership-only mode."""
        return {}, {}

    def _pre_create_resource(
        self,
        waldur_resource: WaldurResource,
        user_context: dict | None = None,
    ) -> None:
        """No-op: cluster is provisioned externally, not by this plugin."""

    # ------------------------------------------------------------------
    # Resource lifecycle (membership-only — no provisioning here)
    # ------------------------------------------------------------------

    def pull_resource(
        self,
        waldur_resource: WaldurResource,
    ) -> BackendResourceInfo | None:
        """Write one CR per ResourceProject with every mapped role and no members.

        Access is decided at token time by the Keycloak mapper, which
        renders the same group names from the same templates, so the CR
        only has to make Rancher bind each (project, role) group: one
        binding per ``role_map`` / ``cluster_role_map`` entry. Nobody's
        roles are read from Waldur, and there is no per-user state to
        report back.

        Returns ``None`` if no Waldur client is configured (treated as
        "missing in backend" by the membership processor, which is
        intentional — the loop has nothing to do without access to
        the source of truth).
        """
        if self.waldur_client is None:
            logger.warning(
                "rancher-kc-crd: waldur_client not configured; pull_resource is a no-op for %s",
                waldur_resource.uuid,
            )
            return None
        resource_dict = self._waldur_resource_to_dict(waldur_resource)
        expected_cr_names: set[str] = set()
        for rp in self._fetch_resource_projects(waldur_resource.uuid):
            body = build_cr_spec(
                resource=resource_dict,
                resource_project=self._resource_project_to_dict(rp),
                backend_settings=self.backend_settings,
            )
            self.crd.apply(body)
            expected_cr_names.add(body["metadata"]["name"])
            cr = self.crd.get(body["metadata"]["name"]) or {}
            self._sync_rp_state_from_cr(rp, cr.get("status") or {})
        self._prune_orphan_crs(resource_dict["uuid"], expected_cr_names)
        return BackendResourceInfo(users=[], usage={})

    def _prune_orphan_crs(self, resource_uuid: str, expected_cr_names: set[str]) -> None:
        """Delete this resource's CRs whose ResourceProject is gone from Waldur.

        List by `waldur.io/resource-uuid` label (set by the translator) so
        we never touch CRs we don't own; intersect with the names we just
        applied to find the strict set of orphans. This is the only place
        CRs get deleted on the membership-sync path -- the operator's own
        kopf delete handler then runs the cascading Rancher + Keycloak
        cleanup.
        """
        for cr in self.crd.list_for_resource(resource_uuid):
            name = (cr.get("metadata") or {}).get("name")
            if not name or name in expected_cr_names:
                continue
            logger.info(
                "Pruning orphan CR %s (resource_uuid=%s — RP no longer in Waldur)",
                name,
                resource_uuid,
            )
            try:
                self.crd.delete(name)
            except Exception as exc:
                logger.warning("Failed to delete orphan CR %s: %s", name, exc)

    # ------------------------------------------------------------------
    # SDK helpers
    # ------------------------------------------------------------------

    def _fetch_resource_projects(self, resource_uuid: uuid_lib.UUID) -> list:
        """All ResourceProjects belonging to a given Resource."""
        return (
            marketplace_provider_resource_projects_list.sync(
                client=self.waldur_client,
                resource_uuid=resource_uuid,
            )
            or []
        )

    # ------------------------------------------------------------------
    # CR phase -> RP state transitions
    # ------------------------------------------------------------------

    def _sync_rp_state_from_cr(self, rp: ResourceProject, cr_status: dict) -> None:
        """Drive Waldur RP.state from operator CR phase.

        - CR phase=Ready and RP currently Creating/Updating/Erred ->
          set_state_ok (lets the homeport UI flip from "Creating" to
          green, and lets a previously-failed RP recover automatically
          once the operator catches up).
        - CR phase=Error -> set_state_erred with aggregated condition
          messages so the failure surfaces on the resource detail page.
        - Anything else (in-flight, terminating, no CR yet) -> leave
          the FSM alone; the next pull cycle will retry.
        """
        phase = cr_status.get("phase")
        if phase == _CR_PHASE_READY:
            if str(rp.state) in _RP_STATES_PROGRESSING:
                self._call_set_rp_state_ok(rp)
        elif phase == _CR_PHASE_ERROR:
            message = self._collect_error_messages(cr_status)
            self._call_set_rp_state_erred(rp, message)

    def _call_set_rp_state_ok(self, rp: ResourceProject) -> None:
        try:
            marketplace_provider_resource_projects_set_state_ok.sync(
                uuid=rp.uuid,
                client=self.waldur_client,
            )
            logger.info("ResourceProject %s -> OK (cr.status.phase=Ready)", rp.uuid.hex)
        except Exception as exc:
            logger.warning("Failed to set ResourceProject %s state to OK: %s", rp.uuid.hex, exc)

    def _call_set_rp_state_erred(self, rp: ResourceProject, error_message: str) -> None:
        body = ResourceProjectErrorMessageRequest(error_message=error_message)
        try:
            marketplace_provider_resource_projects_set_state_erred.sync(
                uuid=rp.uuid,
                client=self.waldur_client,
                body=body,
            )
            logger.warning(
                "ResourceProject %s -> Erred (cr.status.phase=Error): %s",
                rp.uuid.hex,
                error_message or "<no condition message>",
            )
        except Exception as exc:
            logger.warning(
                "Failed to set ResourceProject %s state to Erred: %s",
                rp.uuid.hex,
                exc,
            )

    @staticmethod
    def _collect_error_messages(cr_status: dict) -> str:
        """Flatten failing conditions into a single ; -separated string."""
        msgs = [
            c["message"]
            for c in (cr_status.get("conditions") or [])
            if c.get("status") not in ("True", True) and c.get("message")
        ]
        return "; ".join(msgs)

    @staticmethod
    def _waldur_resource_to_dict(r: WaldurResource) -> dict:
        return {
            "uuid": r.uuid.hex,
            "slug": r.slug,
            # backend_id IS the Rancher cluster ID for a Rancher-flavoured
            # offering (each resource = one downstream cluster). The
            # translator uses it as spec.clusterId.
            "backend_id": getattr(r, "backend_id", "") or "",
            # Slugs surfaced for opt-in human-readable Keycloak group
            # name templates (see render_group_name in translator.py).
            # All are Unset-tolerant -- waldur-api-client returns UNSET
            # rather than "" when the field is absent on a given
            # endpoint shape, so coerce to "" to keep the translator
            # arithmetic clean.
            "customer_slug": getattr(r, "customer_slug", "") or "",
            "project_slug": getattr(r, "project_slug", "") or "",
        }

    @staticmethod
    def _resource_project_to_dict(rp: Any) -> dict:  # noqa: ANN401
        limits = rp.limits.to_dict() if hasattr(rp.limits, "to_dict") else (rp.limits or {})
        return {
            "uuid": rp.uuid.hex,
            "name": rp.name,
            "limits": limits,
            "description": getattr(rp, "description", None),
        }

    # ------------------------------------------------------------------
    # Per-user mutations — no-ops
    # ------------------------------------------------------------------
    #
    # Kept for the direct role-change event path (process_user_role_change),
    # which calls these straight from a Waldur role-grant/revoke webhook.
    # Nothing in the CR depends on who holds a role.

    def add_user(
        self,
        waldur_resource: WaldurResource,  # noqa: ARG002
        username: str,  # noqa: ARG002
        **kwargs: Any,  # noqa: ANN401, ARG002
    ) -> bool:
        """No-op: the grant reaches Rancher through the user's next token."""
        return True

    def remove_user(
        self,
        waldur_resource: WaldurResource,  # noqa: ARG002
        username: str,  # noqa: ARG002
        **kwargs: Any,  # noqa: ANN401, ARG002
    ) -> bool:
        """No-op: the revoke reaches Rancher through the user's next token."""
        return True

    # ------------------------------------------------------------------
    # State changes — no-op in v1 (operator owns the cluster)
    # ------------------------------------------------------------------

    def downscale_resource(self, resource_backend_id: str) -> bool:  # noqa: ARG002
        """No-op: cluster lifecycle is owned by the operator, not this plugin."""
        return True

    def pause_resource(self, resource_backend_id: str) -> bool:  # noqa: ARG002
        """No-op: cluster lifecycle is owned by the operator, not this plugin."""
        return True

    def restore_resource(self, resource_backend_id: str) -> bool:  # noqa: ARG002
        """No-op: cluster lifecycle is owned by the operator, not this plugin."""
        return True

    def get_resource_metadata(self, resource_backend_id: str) -> dict:  # noqa: ARG002
        """Aggregate CR statuses for this Resource into backend_metadata.

        v1 stub returns empty; the wiring depends on the same v1 work
        as ``pull_resource``.
        """
        return {}

    # ------------------------------------------------------------------
    # Helpers used by tests
    # ------------------------------------------------------------------

    def apply_resource_project(
        self,
        resource: dict,
        resource_project: dict,
    ) -> dict[str, Any]:
        """Translate and apply a single ResourceProject CR; return the applied object."""
        body = build_cr_spec(
            resource=resource,
            resource_project=resource_project,
            backend_settings=self.backend_settings,
        )
        return self.crd.apply(body)

    def read_resource_project_status(
        self,
        resource_slug: str,
        resource_project_uuid: str,
    ) -> dict[str, Any]:
        """Fetch a CR and return backend metadata + terminal error."""
        name = cr_name(resource_slug, resource_project_uuid)
        cr = self.crd.get(name)
        status = (cr or {}).get("status") or {}
        return {
            "backend_metadata": build_backend_metadata(status),
            "terminal_error": is_terminal_failure(status),
        }
