"""Waldur-to-Waldur federation backend.

Implements BaseBackend to forward orders from Waldur A to Waldur B,
pull usage back, and synchronize user memberships between instances.
"""

from __future__ import annotations

import datetime
import json
import logging
from http import HTTPStatus
from typing import TYPE_CHECKING, ClassVar, cast
from uuid import UUID

from waldur_api_client.api.marketplace_provider_resources import (
    marketplace_provider_resources_set_effective_id,
    marketplace_provider_resources_set_end_date,
)
from waldur_api_client.api.projects import projects_partial_update
from waldur_api_client.client import AuthenticatedClient
from waldur_api_client.errors import UnexpectedStatus
from waldur_api_client.models.observable_object_type_enum import (
    ObservableObjectTypeEnum,
)
from waldur_api_client.models.oecd_fos_2007_code_enum import OecdFos2007CodeEnum
from waldur_api_client.models.order_state import OrderState
from waldur_api_client.models.patched_project_request import PatchedProjectRequest
from waldur_api_client.models.project import Project
from waldur_api_client.models.request_types import RequestTypes
from waldur_api_client.models.resource import Resource as WaldurResource
from waldur_api_client.models.resource_effective_id_request import (
    ResourceEffectiveIDRequest,
)
from waldur_api_client.models.resource_end_date_request import ResourceEndDateRequest
from waldur_api_client.models.resource_field_enum import ResourceFieldEnum
from waldur_api_client.models.resource_state import ResourceState
from waldur_api_client.types import UNSET
from waldur_site_agent.backend import backends
from waldur_site_agent.backend import utils as backend_utils
from waldur_site_agent.backend.exceptions import BackendError, BackendNotReadyError
from waldur_site_agent.backend.structures import BackendResourceInfo
from waldur_site_agent.common.limit_precision import held_in_waldur_units

from waldur_site_agent_waldur.client import DEFAULT_PROJECT_ROLE_NAME, WaldurClient
from waldur_site_agent_waldur.component_mapping import ComponentMapper
from waldur_site_agent_waldur.enums import EndDateSyncDirection, LimitSyncDirection
from waldur_site_agent_waldur.privileged_accounts import (
    IdentityBridgePrivilegedAccountError,
    note_privileged_account,
    privileged_accounts,
)

if TYPE_CHECKING:
    import stomp.utils
    from waldur_site_agent.common.structures import Offering

logger = logging.getLogger(__name__)

TERMINAL_ERROR_STATES = {OrderState.ERRED, OrderState.CANCELED, OrderState.REJECTED}


def _source_project_uuid(project_backend_id: str) -> UUID | None:
    """Return the Waldur A project in a Waldur B project's ``{customer}_{project}`` backend_id.

    None for a backend_id of another form, which this plugin did not write.
    """
    customer_uuid, _, project_uuid = project_backend_id.partition("_")
    try:
        UUID(customer_uuid)
        return UUID(project_uuid)
    except ValueError:
        return None


class WaldurBackend(backends.BaseBackend):
    """Backend that federates to another Waldur instance.

    Creates resources on Waldur B via marketplace orders, pulls usage back
    with optional component conversion, and synchronizes user memberships.
    """

    supports_async_orders = True
    supports_cycle_preflight = True
    requires_source_project = True
    # Every resource federated from a given source project maps onto the same Waldur B
    # project (backend_id = "{customer_uuid}_{project_uuid}"), so all resources share
    # one project membership. See BaseBackend.shared_project_membership.
    shared_project_membership = True
    handled_resource_states: ClassVar[list] = [
        ResourceState.OK,
        ResourceState.ERRED,
        ResourceState.CREATING,
    ]

    def __init__(
        self, backend_settings: dict, backend_components: dict[str, dict]
    ) -> None:
        """Read the target Waldur settings and create the Waldur B client."""
        super().__init__(backend_settings, backend_components)
        self.backend_type = "waldur"

        # Required settings
        for key in (
            "target_api_url",
            "target_api_token",
            "target_offering_uuid",
            "target_customer_uuid",
        ):
            if key not in backend_settings:
                msg = f"Missing required backend setting: {key}"
                raise ValueError(msg)

        self.target_offering_uuid = backend_settings["target_offering_uuid"]
        self.target_customer_uuid = backend_settings["target_customer_uuid"]
        self.user_match_field = backend_settings.get("user_match_field", "cuid")
        self.user_resolve_method = backend_settings.get("user_resolve_method", "identity_bridge")
        self.identity_bridge_source = backend_settings.get("identity_bridge_source", "")
        self.order_poll_timeout = int(backend_settings.get("order_poll_timeout", 300))
        self.order_poll_interval = int(backend_settings.get("order_poll_interval", 5))
        self.user_not_found_action = backend_settings.get("user_not_found_action", "warn")
        self.role_mapping: dict[str, str] = backend_settings.get("role_mapping", {})
        self.fetch_consented_users_only: bool = backend_settings.get(
            "fetch_consented_users_only", False
        )
        self.end_date_sync_direction = EndDateSyncDirection(
            backend_settings.get(
                "end_date_sync_direction", EndDateSyncDirection.BIDIRECTIONAL
            )
        )
        self.limit_sync_direction = LimitSyncDirection(
            backend_settings.get("limit_sync_direction", LimitSyncDirection.B_TO_A)
        )

        self.client: WaldurClient = WaldurClient(
            api_url=backend_settings["target_api_url"],
            api_token=backend_settings["target_api_token"],
            offering_uuid=self.target_offering_uuid,
        )

        self.component_mapper = ComponentMapper(backend_components)

        # Cache for resolved user UUIDs on Waldur B: local_identifier -> remote_uuid
        self._user_uuid_cache: dict[str, UUID | None] = {}

    # --- Abstract Method Implementations ---

    def remote_waldur_base_urls(self) -> list[str]:
        """Waldur B is this backend's target, so its errors are backend errors."""
        return [self.client.base_url]

    def ping(self, raise_exception: bool = False) -> bool:
        """Check connectivity to Waldur B."""
        try:
            return self.client.ping()
        except Exception as e:
            if raise_exception:
                raise BackendError(f"Waldur B not reachable: {e}") from e
            logger.exception("Waldur B not reachable")
            return False

    def run_preflight(self) -> None:
        """Verify Waldur B resources and orders APIs respond before processing."""
        if self.ping():
            return
        msg = (
            f"Waldur B not reachable at {self.client.api_url} "
            "(marketplace resources or orders API check failed)"
        )
        logger.warning(msg)
        raise BackendNotReadyError(msg)

    def diagnostics(self) -> bool:
        """Log diagnostic information about the Waldur B connection."""
        logger.info("Waldur federation backend diagnostics:")
        logger.info("  Target API URL: %s", self.client.api_url)
        logger.info("  Target offering UUID: %s", self.target_offering_uuid)
        logger.info("  Target customer UUID: %s", self.target_customer_uuid)
        logger.info("  User match field: %s", self.user_match_field)
        if self.role_mapping:
            logger.info("  Role mapping: %s", self.role_mapping)
        logger.info("  Component mapper passthrough: %s", self.component_mapper.is_passthrough)
        return self.ping()

    def list_components(self) -> list[str]:
        """Return source component names from configuration."""
        return list(self.backend_components.keys())

    def _get_project_description(self, waldur_resource: WaldurResource) -> str:
        """Extract project description from a Waldur resource, defaulting to empty string."""
        if isinstance(waldur_resource.project_description, type(UNSET)):
            return ""
        return waldur_resource.project_description

    def sync_resource_project(
        self,
        waldur_resource: WaldurResource,
        source_project: Project | None = None,
    ) -> None:
        """Sync project metadata from Waldur A to the corresponding project on Waldur B.

        Pushes the project description, the OECD FOS 2007 code, the industry flag
        and the science sub-domain. Only fields that differ on Waldur B are sent.

        ``source_project`` is the Waldur A project pre-fetched by core (see
        ``requires_source_project``). The OECD/industry/science fields are read
        from it. When it is ``None`` (fetch failed) only the description, which
        is carried on the resource, is synced.

        The science sub-domain is per-instance, so it is matched by its
        portable ``code`` (e.g. ``"1.1"``): the code is read from Waldur A and
        resolved to Waldur B's own sub-domain UUID. If Waldur B has no
        sub-domain with that code, the field is left unchanged and a warning is
        logged.
        """
        project_uuid = waldur_resource.project_uuid
        customer_uuid = waldur_resource.customer_uuid

        if not project_uuid:
            return

        backend_id = f"{customer_uuid}_{project_uuid}"

        existing = self.client.find_project_by_backend_id(backend_id)
        if not existing:
            return

        changes: dict = {}

        description = self._get_project_description(waldur_resource)
        if description and existing.get("description", "") != description:
            changes["description"] = description

        if source_project is not None:
            a_oecd = source_project.oecd_fos_2007_code
            if (a_oecd or None) != (existing.get("oecd_fos_2007_code") or None):
                changes["oecd_fos_2007_code"] = (
                    a_oecd if isinstance(a_oecd, OecdFos2007CodeEnum) else None
                )
            a_is_industry = source_project.is_industry
            if a_is_industry != existing.get("is_industry"):
                changes["is_industry"] = a_is_industry

            a_sub_domain_code = source_project.science_sub_domain_code or None
            b_sub_domain_code = existing.get("science_sub_domain_code") or None
            if a_sub_domain_code != b_sub_domain_code:
                if a_sub_domain_code is None:
                    changes["science_sub_domain"] = None
                else:
                    b_sub_domain_uuid = self.client.find_science_sub_domain_by_code(
                        a_sub_domain_code
                    )
                    if b_sub_domain_uuid is not None:
                        changes["science_sub_domain"] = b_sub_domain_uuid
                    else:
                        logger.warning(
                            "Science sub-domain code %s from project %s not found "
                            "on Waldur B; skipping science_sub_domain sync for "
                            "backend_id=%s",
                            a_sub_domain_code,
                            project_uuid,
                            backend_id,
                        )

        if changes:
            logger.info(
                "Syncing project metadata for backend_id=%s (fields: %s)",
                backend_id,
                ", ".join(sorted(changes)),
            )
            try:
                self.client.update_project(existing["uuid"], **changes)
            except UnexpectedStatus as e:
                logger.warning(
                    "Could not sync project metadata for backend_id=%s (status %s): %s",
                    backend_id,
                    e.status_code,
                    e,
                )

    def _pre_create_resource(
        self,
        waldur_resource: WaldurResource,
        user_context: dict | None = None,
    ) -> None:
        """Find or create the project on Waldur B before creating the resource.

        Uses backend_id = "{customer_uuid}_{project_uuid}" to track
        the mapping between Waldur A and Waldur B projects.
        """
        del user_context

        project_uuid = waldur_resource.project_uuid
        customer_uuid = waldur_resource.customer_uuid
        project_name = waldur_resource.project_name or f"Project {project_uuid}"
        project_description = self._get_project_description(waldur_resource)

        if not project_uuid:
            msg = "No project UUID in Waldur resource"
            raise BackendError(msg)

        project_end_date = None
        if self.end_date_sync_direction != EndDateSyncDirection.DISABLED:
            project_end_date = waldur_resource.project_end_date or None

        backend_id = f"{customer_uuid}_{project_uuid}"
        customer_url = self.client.get_customer_url(self.target_customer_uuid)

        project = self.client.find_or_create_project(
            customer_url=customer_url,
            name=project_name,
            backend_id=backend_id,
            description=project_description,
            end_date=project_end_date,
        )

        if not project or not project.get("uuid"):
            msg = f"Failed to find or create project on Waldur B for backend_id={backend_id}"
            raise BackendError(msg)

        logger.info(
            "Waldur B project ready: uuid=%s, backend_id=%s",
            project["uuid"],
            backend_id,
        )

    def create_resource_with_id(
        self,
        waldur_resource: WaldurResource,
        resource_backend_id: str,
        user_context: dict | None = None,
    ) -> BackendResourceInfo:
        """Create a resource on Waldur B via a marketplace order (non-blocking).

        Overrides BaseBackend.create_resource_with_id because the Waldur
        federation backend creates resources via marketplace orders on the
        target instance, not via the generic client.create_resource() path.

        Returns immediately after order submission. The target resource UUID
        is available on the order response (the resource is created in
        CREATING state). Order completion is tracked via ``pending_order_id``
        and checked by ``check_pending_order()`` on subsequent polling cycles.

        The target resource UUID is stored as ``backend_id`` on the source
        resource (Waldur A) by the core processor. The agent does NOT set
        ``backend_id`` on the target resource (Waldur B) — that is managed
        by B's own service provider.

        Steps:
            1. Find/create project on Waldur B (_pre_create_resource)
            2. Create marketplace order on Waldur B
            3. Return resource info with pending_order_id for async tracking
        """
        logger.info("Creating resource in the backend with ID: %s", resource_backend_id)

        # Pre-create: find or create project on Waldur B
        self._pre_create_resource(waldur_resource, user_context)

        # Collect and convert limits
        _backend_limits, waldur_limits = self._collect_resource_limits(waldur_resource)
        target_limits = self.component_mapper.convert_limits_to_target(waldur_limits)

        # Find the project on Waldur B
        project_uuid = waldur_resource.project_uuid
        customer_uuid = waldur_resource.customer_uuid
        project_backend_id = f"{customer_uuid}_{project_uuid}"
        project = self.client.find_project_by_backend_id(project_backend_id)

        if not project:
            msg = f"Project not found on Waldur B for backend_id={project_backend_id}"
            raise BackendError(msg)

        project_url = self.client.get_project_url(project["uuid"])
        offering_url = self.client.get_offering_url()

        # Create the order
        attributes = {
            "name": waldur_resource.name or "",
        }

        # Forward configured source attributes to the target order
        resource_attrs = waldur_resource.attributes
        if resource_attrs and not isinstance(resource_attrs, type(UNSET)):
            passthrough_keys = self.backend_settings.get("passthrough_attributes", [])
            if passthrough_keys:
                attrs_dict = resource_attrs.to_dict()
                for key in passthrough_keys:
                    if key in attrs_dict:
                        attributes[key] = attrs_dict[key]

        # Forward end_date to the target order so the B resource
        # gets the same termination date as the A resource.
        end_date = getattr(waldur_resource, "end_date", None)
        if end_date and not isinstance(end_date, type(UNSET)):
            attributes["end_date"] = (
                end_date.isoformat() if hasattr(end_date, "isoformat") else str(end_date)
            )

        logger.info(
            "Creating marketplace order on Waldur B: offering=%s, project=%s, limits=%s",
            self.target_offering_uuid,
            project["uuid"],
            target_limits,
        )

        try:
            order = self.client.create_marketplace_order(
                project_url=project_url,
                offering_url=offering_url,
                limits=target_limits,
                attributes=attributes,
            )
        except UnexpectedStatus as e:
            if e.status_code == HTTPStatus.BAD_REQUEST:
                error_detail = e.content.decode(errors="ignore")
                msg = f"Target Waldur rejected order (HTTP 400): {error_detail}"
                raise BackendError(msg) from e
            raise

        order_uuid = order.uuid if not isinstance(order.uuid, type(UNSET)) else None
        if not order_uuid:
            msg = "Order created but no UUID returned"
            raise BackendError(msg)

        # Target resource UUID is available immediately on the order response
        resource_uuid = order.marketplace_resource_uuid
        if isinstance(resource_uuid, type(UNSET)) or not resource_uuid:
            msg = f"Order {order_uuid} created but no marketplace_resource_uuid returned"
            raise BackendError(msg)

        target_resource_uuid = str(resource_uuid)
        target_order_uuid = str(order_uuid)

        logger.info(
            "Order submitted on Waldur B: order_uuid=%s, resource_uuid=%s (non-blocking)",
            target_order_uuid,
            target_resource_uuid,
        )

        # Return immediately — order completion deferred to check_pending_order()
        return BackendResourceInfo(
            backend_id=target_resource_uuid,
            pending_order_id=target_order_uuid,
            limits=waldur_limits,
        )

    def check_pending_order(self, order_backend_id: str) -> bool:
        """Check if target order on Waldur B has completed.

        Args:
            order_backend_id: Target order UUID on Waldur B.

        Returns:
            True if target order completed successfully, False if still pending.

        Raises:
            BackendError: If the target order failed or was cancelled.
        """
        try:
            target_order = self.client.get_order(UUID(order_backend_id))
        except UnexpectedStatus as e:
            if e.status_code >= HTTPStatus.INTERNAL_SERVER_ERROR:
                raise BackendNotReadyError(
                    f"Waldur B temporarily unavailable (HTTP {e.status_code}) "
                    f"while checking order {order_backend_id}, will retry"
                ) from e
            raise

        if target_order.state == OrderState.DONE:
            logger.info("Target order %s completed successfully", order_backend_id)
            return True

        if target_order.state in TERMINAL_ERROR_STATES:
            msg = f"Target order {order_backend_id} failed: {target_order.state}"
            raise BackendError(msg)

        logger.info(
            "Target order %s still in state %s", order_backend_id, target_order.state
        )
        return False

    def delete_resource(
        self,
        waldur_resource: WaldurResource,
        **kwargs: str,
    ) -> str | None:
        """Terminate resource on Waldur B via a marketplace order (non-blocking).

        When the resource is already ``Terminating`` on Waldur B, adopts an
        in-flight ( existing ) TERMINATE order instead of submitting a duplicate request.

        Returns:
            Target order UUID when a termination order was submitted on Waldur B,
            or when an existing in-flight terminate order was adopted.
            None when deletion was skipped (empty backend_id, resource missing,
            or resource already terminated on Waldur B).
        """
        del kwargs
        resource_backend_id = waldur_resource.backend_id
        if not resource_backend_id or not resource_backend_id.strip():
            logger.warning("Empty backend_id for resource, skipping deletion")
            return None

        resource_uuid = UUID(resource_backend_id)
        try:
            b_resource = self.client.get_marketplace_resource(resource_uuid)
        except Exception:
            logger.warning("Resource %s not found on Waldur B, skipping", resource_backend_id)
            return None

        state = b_resource.state
        if isinstance(state, type(UNSET)):
            msg = f"Resource {resource_backend_id} on Waldur B has no state"
            raise BackendError(msg)

        if state == ResourceState.TERMINATED:
            logger.info("Resource %s already terminated on Waldur B", resource_backend_id)
            return None

        if state == ResourceState.TERMINATING:
            return self._adopt_in_flight_terminate_order(resource_uuid, resource_backend_id)

        if state in (ResourceState.CREATING, ResourceState.UPDATING):
            raise BackendNotReadyError(
                f"Resource {resource_backend_id} on Waldur B is in state {state}, "
                "cannot terminate yet"
            )

        if state not in (ResourceState.OK, ResourceState.ERRED):
            msg = f"Resource {resource_backend_id} on Waldur B is in unexpected state {state}"
            raise BackendError(msg)

        order_uuid = self.client.create_terminate_order(resource_uuid)
        logger.info(
            "Termination order %s submitted for resource %s on Waldur B (non-blocking)",
            order_uuid,
            resource_backend_id,
        )
        return str(order_uuid)

    def _adopt_in_flight_terminate_order(
        self, resource_uuid: UUID, resource_backend_id: str
    ) -> str:
        """Link to an existing in-flight TERMINATE order on Waldur B."""
        order = self.client.get_in_flight_order(resource_uuid, RequestTypes.TERMINATE)
        if order is None:
            msg = (
                f"Resource {resource_backend_id} is Terminating on Waldur B "
                "but no in-flight TERMINATE order was found"
            )
            raise BackendError(msg)
        logger.info(
            "Resource %s already terminating on Waldur B, adopting order %s",
            resource_backend_id,
            order.uuid,
        )
        return str(order.uuid)

    def sync_resource_limits(
        self,
        waldur_resource: WaldurResource,
        waldur_rest_client: AuthenticatedClient,
    ) -> None:
        """Reconcile resource limits between Waldur A and the backend (Waldur B).

        Behavior depends on the ``limit_sync_direction`` setting:
        - ``"b_to_a"`` (default): Waldur B is the source of truth; pull B's
          limits into A (the generic reconciliation in ``BaseBackend``).
        - ``"disabled"``: no reconciliation; limits change only through orders.
        """
        if self.limit_sync_direction == LimitSyncDirection.DISABLED:
            logger.info(
                "Limit sync disabled for resource %s (%s), skipping",
                waldur_resource.name,
                waldur_resource.backend_id,
            )
            return
        super().sync_resource_limits(waldur_resource, waldur_rest_client)

    def set_resource_limits(
        self, resource_backend_id: str, limits: dict[str, int]
    ) -> str | None:
        """Update resource limits on Waldur B via an update order (non-blocking).

        Returns:
            Target order UUID when an update order was submitted on Waldur B.
        """
        target_limits = self.component_mapper.convert_limits_to_target(limits)
        current_limits = self.client.get_resource_limits(resource_backend_id)
        if target_limits and all(
            current_limits.get(key) == value for key, value in target_limits.items()
        ):
            logger.info(
                "Limits for resource %s already in sync on Waldur B (%s), skipping update order",
                resource_backend_id,
                target_limits,
            )
            return None
        try:
            order_uuid = self.client.create_update_order(
                resource_uuid=UUID(resource_backend_id),
                limits=target_limits,
            )
            logger.info(
                "Update limits order %s submitted for resource %s (non-blocking)",
                order_uuid,
                resource_backend_id,
            )
            return str(order_uuid)
        except BackendError:
            logger.exception(
                "Failed to update limits for resource %s on Waldur B", resource_backend_id
            )
            raise

    def get_resource_limits(self, resource_backend_id: str) -> dict[str, int]:
        """Get resource limits from Waldur B converted to source component names."""
        target_limits = self.client.get_resource_limits(resource_backend_id)
        if not target_limits:
            return {}

        source_limits_float = self.component_mapper.convert_usage_from_target(
            {key: float(value) for key, value in target_limits.items()}
        )

        # Kept as a fraction where B holds one (a target with ``decimal_places``): the
        # limits sync writes these back to A every cycle, and flooring here would
        # overwrite A's fractional order with its floor.
        source_limits = {
            key: held_in_waldur_units(value, 1) for key, value in source_limits_float.items()
        }

        return cast("dict[str, int]", source_limits)

    def _collect_resource_limits(
        self, waldur_resource: WaldurResource
    ) -> tuple[dict[str, int], dict[str, int]]:
        """Collect limits from Waldur resource.

        For the Waldur federation backend, backend_limits and waldur_limits
        are the same since conversion happens at the component mapper level.
        """
        waldur_limits: dict[str, int] = {}
        limits = waldur_resource.limits

        if not limits or isinstance(limits, type(UNSET)):
            return {}, {}

        for component_key in self.backend_components:
            if component_key in limits:
                waldur_limits[component_key] = limits[component_key]

        # For Waldur federation, backend_limits = waldur_limits
        # (conversion to target happens separately via component_mapper)
        return waldur_limits, waldur_limits

    def downscale_resource(self, resource_backend_id: str) -> bool:
        """Downscaling not directly supported via Waldur API."""
        logger.info(
            "Downscale not supported for Waldur federation resource %s", resource_backend_id
        )
        return True

    def pause_resource(self, resource_backend_id: str) -> bool:
        """Pausing not directly supported via Waldur API."""
        logger.info("Pause not supported for Waldur federation resource %s", resource_backend_id)
        return True

    def restore_resource(self, resource_backend_id: str) -> bool:
        """Restore not directly supported via Waldur API."""
        logger.info("Restore not supported for Waldur federation resource %s", resource_backend_id)
        return True

    def get_resource_metadata(self, resource_backend_id: str) -> dict:
        """Return metadata about the resource on Waldur B."""
        return {"waldur_b_resource_uuid": resource_backend_id}

    # --- Effective ID ---

    def get_effective_id(self, resource_backend_id: str) -> str:
        """Get the backend_id of the resource on Waldur B (to use as effective_id on Waldur A).

        The resource_backend_id is the UUID of the resource on Waldur B.
        Waldur B's own provider assigns a backend_id to that resource
        (e.g., a SLURM allocation name). We read that and return it.

        Only fetches the ``backend_id`` field to avoid transferring the
        full resource payload.

        Args:
            resource_backend_id: UUID of the resource on Waldur B.

        Returns:
            The backend_id from Waldur B, or empty string if not available.
        """
        try:
            resource = self.client.get_marketplace_resource(
                UUID(resource_backend_id),
                field=[ResourceFieldEnum.BACKEND_ID],
            )
            if resource is None:
                return ""
            backend_id = resource.backend_id
            if isinstance(backend_id, type(UNSET)) or not backend_id:
                return ""
            return backend_id
        except Exception:
            logger.exception(
                "Failed to get effective_id for resource %s from Waldur B",
                resource_backend_id,
            )
            return ""

    def sync_resource_effective_id(
        self,
        waldur_resource: WaldurResource,
        waldur_rest_client: AuthenticatedClient,
    ) -> None:
        """Sync effective_id from Waldur B to Waldur A for a resource.

        Reads the backend_id assigned by B's own provider and writes it
        to the Waldur A resource as effective_id. Skips if unchanged.

        Args:
            waldur_resource: The resource on Waldur A.
            waldur_rest_client: Authenticated client for the Waldur A API.
        """
        resource_backend_id = waldur_resource.backend_id
        if isinstance(resource_backend_id, type(UNSET)) or not resource_backend_id:
            return

        effective_id = self.get_effective_id(resource_backend_id)
        if not effective_id:
            return

        current_effective_id = getattr(waldur_resource, "effective_id", "")
        if isinstance(current_effective_id, type(UNSET)):
            current_effective_id = ""

        if effective_id == current_effective_id:
            return

        logger.info(
            "Syncing effective_id for resource %s (%s): %s -> %s",
            waldur_resource.name,
            waldur_resource.backend_id,
            current_effective_id,
            effective_id,
        )
        marketplace_provider_resources_set_effective_id.sync(
            client=waldur_rest_client,
            uuid=waldur_resource.uuid.hex,
            body=ResourceEffectiveIDRequest(effective_id=effective_id),
        )

    def _pull_backend_resource(
        self, resource_backend_id: str
    ) -> BackendResourceInfo | None:
        """Pull resource data from Waldur B, including backend_id for effective_id sync."""
        logger.info("Pulling resource %s from Waldur B", resource_backend_id)

        resource = self.client.get_marketplace_resource(UUID(resource_backend_id))
        if resource is None:
            logger.warning("Resource %s not found on Waldur B", resource_backend_id)
            return None

        # Extract Waldur B's backend_id as effective_id
        effective_id = ""
        backend_id_val = resource.backend_id
        if not isinstance(backend_id_val, type(UNSET)) and backend_id_val:
            effective_id = backend_id_val

        users = self.client.list_resource_users(resource_backend_id)

        report = self._get_usage_report([resource_backend_id])
        usage = report.get(resource_backend_id)

        if usage is None:
            empty_usage: dict[str, float] = dict.fromkeys(self.backend_components, 0.0)
            usage = {"TOTAL_ACCOUNT_USAGE": empty_usage}

        return BackendResourceInfo(
            backend_id=resource_backend_id,
            effective_id=effective_id,
            users=users,
            usage=usage,
        )

    # --- Usage Reporting ---

    def _get_usage_report(
        self, resource_backend_ids: list[str]
    ) -> dict[str, dict[str, dict[str, float]]]:
        """Pull current-month usage from Waldur B and reverse-convert via ComponentMapper.

        The billing period is mandatory: an unfiltered query returns every month
        Waldur B has ever recorded and sums them into the current one.
        """
        now = backend_utils.get_current_time_in_timezone(self.timezone)
        billing_period = datetime.date(now.year, now.month, 1)

        report: dict[str, dict[str, dict[str, float]]] = {}

        for resource_id in resource_backend_ids:
            try:
                resource_report = self._get_single_resource_usage(
                    resource_id, billing_period=billing_period
                )
                report[resource_id] = resource_report
            except Exception:
                logger.exception("Failed to get usage for resource %s", resource_id)
                # Return empty usage for this resource
                empty_usage: dict[str, float] = dict.fromkeys(self.backend_components, 0.0)
                report[resource_id] = {"TOTAL_ACCOUNT_USAGE": empty_usage}

        return report

    def _get_single_resource_usage(
        self,
        resource_id: str,
        billing_period: datetime.date | None = None,
    ) -> dict[str, dict[str, float]]:
        """Get usage report for a single resource from Waldur B."""
        resource_uuid = UUID(resource_id)

        # Fetch total component usages
        component_usages = self.client.get_component_usages(
            resource_uuid, billing_period=billing_period
        )
        target_total_usage: dict[str, float] = {}
        for usage in component_usages:
            comp_type = usage.type_ if not isinstance(usage.type_, type(UNSET)) else None
            raw_usage = usage.usage if not isinstance(usage.usage, type(UNSET)) else 0
            comp_usage = float(raw_usage) if raw_usage else 0.0
            if comp_type:
                target_total_usage[comp_type] = (
                    target_total_usage.get(comp_type, 0) + comp_usage
                )

        # Reverse-convert total usage
        source_total_usage = self.component_mapper.convert_usage_from_target(target_total_usage)

        # Ensure all configured components are present
        for comp in self.backend_components:
            if comp not in source_total_usage:
                source_total_usage[comp] = 0.0

        resource_report: dict[str, dict[str, float]] = {
            "TOTAL_ACCOUNT_USAGE": source_total_usage,
        }

        # Fetch per-user usages
        user_usages = self.client.get_component_user_usages(
            resource_uuid, billing_period=billing_period
        )

        # Group user usages by username and component
        per_user_target: dict[str, dict[str, float]] = {}
        for user_usage in user_usages:
            username = (
                user_usage.username
                if not isinstance(user_usage.username, type(UNSET))
                else None
            )
            comp_type = (
                user_usage.component_type
                if not isinstance(user_usage.component_type, type(UNSET))
                else None
            )
            raw_user_usage = (
                user_usage.usage
                if not isinstance(user_usage.usage, type(UNSET))
                else 0
            )
            usage_val = float(raw_user_usage) if raw_user_usage else 0.0

            if username and comp_type:
                if username not in per_user_target:
                    per_user_target[username] = {}
                per_user_target[username][comp_type] = (
                    per_user_target[username].get(comp_type, 0) + usage_val
                )

        # Reverse-convert per-user usage
        for username, target_usage in per_user_target.items():
            source_usage = self.component_mapper.convert_usage_from_target(target_usage)
            resource_report[username] = source_usage

        # Round to 2 decimals
        return {
            key: {comp: round(value, 2) for comp, value in usage.items()}
            for key, usage in resource_report.items()
        }

    def get_usage_report_for_period(
        self, resource_backend_ids: list[str], year: int, month: int,
        waldur_resource: WaldurResource | None = None,
    ) -> dict[str, dict[str, dict[str, float]]]:
        """Pull usage from Waldur B for a specific billing period."""
        del waldur_resource
        billing_period = datetime.date(year, month, 1)
        report: dict[str, dict[str, dict[str, float]]] = {}

        for resource_id in resource_backend_ids:
            try:
                resource_report = self._get_single_resource_usage(
                    resource_id, billing_period=billing_period
                )
                report[resource_id] = resource_report
            except Exception:
                logger.exception(
                    "Failed to get usage for resource %s (period %s-%s)",
                    resource_id, year, month,
                )
                empty_usage: dict[str, float] = dict.fromkeys(self.backend_components, 0.0)
                report[resource_id] = {"TOTAL_ACCOUNT_USAGE": empty_usage}

        return report

    # --- User/Membership Sync ---

    def _map_role(self, source_role: str) -> str:
        """Map a source (Waldur A) role name to a target (Waldur B) role name.

        Uses the ``role_mapping`` backend setting if configured, otherwise
        passes the role name through unchanged.
        """
        if self.role_mapping and source_role in self.role_mapping:
            target_role = self.role_mapping[source_role]
            logger.info("Mapped role %s -> %s", source_role, target_role)
            return target_role
        return source_role

    def _resolve_remote_user(
        self, local_username: str, attributes: dict | None = None,
    ) -> UUID | None:
        """Resolve a local username to a user UUID on Waldur B.

        Uses the configured user_match_field to look up the user.
        Results are cached to minimize API calls.

        Args:
            local_username: Username or CUID to resolve.
            attributes: Optional user profile attributes for identity bridge calls.
        """
        if local_username in self._user_uuid_cache:
            return self._user_uuid_cache[local_username]

        remote_uuid: UUID | None = None
        privileged = False

        if self.user_resolve_method == "identity_bridge":
            if not self.identity_bridge_source:
                logger.error(
                    "identity_bridge_source is required when "
                    "user_resolve_method=identity_bridge"
                )
            elif privileged_accounts.is_known(self.client.base_url, local_username):
                # Already refused this cycle (possibly by the profile push):
                # don't ask the bridge again, and don't log again.
                privileged = True
            else:
                try:
                    remote_uuid = self.client.resolve_user_via_identity_bridge(
                        local_username, self.identity_bridge_source,
                        attributes=attributes,
                    )
                except IdentityBridgePrivilegedAccountError:
                    privileged = True
                    note_privileged_account(self.client.base_url, local_username)
        elif self.user_resolve_method == "user_field":
            field = (
                self.user_match_field
                if self.user_match_field in ("email", "username")
                else "username"
            )
            remote_uuid = self.client.resolve_user_by_field(local_username, field)
        elif self.user_resolve_method == "remote_eduteams":
            if self.user_match_field == "cuid":
                remote_uuid = self.client.resolve_user_by_cuid(local_username)
            elif self.user_match_field in ("email", "username"):
                remote_uuid = self.client.resolve_user_by_field(
                    local_username, self.user_match_field
                )
            else:
                logger.error("Unknown user_match_field: %s", self.user_match_field)
        else:
            logger.error("Unknown user_resolve_method: %s", self.user_resolve_method)

        if remote_uuid is not None:
            self._user_uuid_cache[local_username] = remote_uuid

        if remote_uuid is None:
            if privileged:
                # The WARNING was logged when the refusal was first seen.
                if self.user_not_found_action == "fail":
                    msg = (
                        f"User {local_username} is a staff, support or identity "
                        "manager account on Waldur B, which the Identity Bridge "
                        "only lets a staff caller push"
                    )
                    raise BackendError(msg)
                return None
            if self.user_not_found_action == "fail":
                msg = (
                    f"User {local_username} not found on Waldur B "
                    f"(match_field={self.user_match_field})"
                )
                raise BackendError(msg)
            logger.warning(
                "User %s not found on Waldur B (match_field=%s)",
                local_username,
                self.user_match_field,
            )

        return remote_uuid

    def add_user(self, waldur_resource: WaldurResource, username: str, **kwargs: str) -> bool:
        """Add a single user to the resource's project on Waldur B."""
        resource_backend_id = waldur_resource.backend_id
        project_uuid = self._get_resource_project_uuid(resource_backend_id)
        if not project_uuid:
            logger.error(
                "Cannot find project for resource %s on Waldur B", resource_backend_id
            )
            return False

        # Use CUID for identity bridge resolution when available
        identity = kwargs.get("user_cuid") or username
        remote_user_uuid = self._resolve_remote_user(identity)
        if not remote_user_uuid:
            return False

        source_role = kwargs.get("role_name") or DEFAULT_PROJECT_ROLE_NAME
        target_role = self._map_role(source_role)
        self.client.add_user_to_project(
            project_uuid=project_uuid,
            user_uuid=remote_user_uuid,
            role_name=target_role,
        )
        logger.info(
            "Added user %s to Waldur B project %s (role %s)",
            username, project_uuid, target_role,
        )
        return True

    def remove_user(self, waldur_resource: WaldurResource, username: str, **kwargs: str) -> bool:
        """Remove a single user from the resource's project on Waldur B."""
        resource_backend_id = waldur_resource.backend_id
        project_uuid = self._get_resource_project_uuid(resource_backend_id)
        if not project_uuid:
            logger.error(
                "Cannot find project for resource %s on Waldur B", resource_backend_id
            )
            return False

        # Use CUID for identity bridge resolution when available
        identity = kwargs.get("user_cuid") or username
        remote_user_uuid = self._resolve_remote_user(identity)
        if not remote_user_uuid:
            return False

        source_role = kwargs.get("role_name") or DEFAULT_PROJECT_ROLE_NAME
        target_role = self._map_role(source_role)
        self.client.remove_user_from_project(
            project_uuid=project_uuid,
            user_uuid=remote_user_uuid,
            role_name=target_role,
        )
        logger.info(
            "Removed user %s from Waldur B project %s (role %s)",
            username, project_uuid, target_role,
        )
        return True

    def add_users_to_resource(
        self, waldur_resource: WaldurResource, user_ids: set[str], **kwargs: dict
    ) -> set[str]:
        """Add users to the resource's project on Waldur B."""
        resource_backend_id = waldur_resource.backend_id
        if not user_ids:
            return set()

        logger.info(
            "Adding %d users to Waldur B resource %s",
            len(user_ids),
            resource_backend_id,
        )

        # Get the project UUID from the resource on Waldur B
        project_uuid = self._get_resource_project_uuid(resource_backend_id)
        if not project_uuid:
            logger.error(
                "Cannot find project for resource %s on Waldur B", resource_backend_id
            )
            return set()

        # Extract CUID and attribute mappings for identity resolution
        user_cuids: dict = kwargs.get("user_cuids", {})
        user_attributes: dict = kwargs.get("user_attributes", {})
        user_roles: dict = kwargs.get("user_roles", {})

        added_users: set[str] = set()
        for username in user_ids:
            try:
                # Use CUID (user_username) for identity bridge resolution
                # when available, falling back to offering username
                identity = user_cuids.get(username, username)
                attributes = user_attributes.get(username)
                remote_user_uuid = self._resolve_remote_user(
                    identity, attributes=attributes,
                )
                if remote_user_uuid:
                    source_role = user_roles.get(username, DEFAULT_PROJECT_ROLE_NAME)
                    target_role = self._map_role(source_role)
                    self.client.add_user_to_project(
                        project_uuid=project_uuid,
                        user_uuid=remote_user_uuid,
                        role_name=target_role,
                    )
                    added_users.add(username)
                    logger.info("Added user %s to Waldur B project %s", username, project_uuid)
            except BackendError:
                logger.exception("Failed to add user %s to Waldur B", username)
            except Exception:
                logger.exception("Unexpected error adding user %s to Waldur B", username)

        return added_users

    def remove_users_from_resource(
        self, waldur_resource: WaldurResource, usernames: set[str], **kwargs: dict
    ) -> list[str]:
        """Remove users from the resource's project on Waldur B."""
        resource_backend_id = waldur_resource.backend_id
        if not usernames:
            return []

        logger.info(
            "Removing %d users from Waldur B resource %s",
            len(usernames),
            resource_backend_id,
        )

        project_uuid = self._get_resource_project_uuid(resource_backend_id)
        if not project_uuid:
            logger.error(
                "Cannot find project for resource %s on Waldur B", resource_backend_id
            )
            return []

        # Extract CUID and role mappings for identity resolution and role-aware delete
        user_cuids: dict = kwargs.get("user_cuids", {})
        user_roles: dict = kwargs.get("user_roles", {})

        b_roles_by_uuid: dict[str, str] = self._fetch_b_side_roles(project_uuid)

        removed_users: list[str] = []
        for username in usernames:
            try:
                # Use CUID for identity bridge resolution when available
                identity = user_cuids.get(username, username)
                remote_user_uuid = self._resolve_remote_user(identity)
                if not remote_user_uuid:
                    # Deliberately not reported as removed. None here means
                    # either "no such person on Waldur B" or "the lookup
                    # failed": every resolver swallows its errors and returns
                    # None, and the default user_not_found_action only warns.
                    # Releasing an account because a remote call timed out is
                    # exactly what the caller's confirmation rule exists to
                    # prevent, so the account waits for a cycle that can tell.
                    continue

                source_role = user_roles.get(username)
                target_role: str | None
                if source_role:
                    target_role = self._map_role(source_role)
                else:
                    target_role = b_roles_by_uuid.get(str(remote_user_uuid))

                if not target_role:
                    logger.warning(
                        "Cannot determine role for user %s on Waldur B project %s; "
                        "skipping remove",
                        username, project_uuid,
                    )
                    continue

                self.client.remove_user_from_project(
                    project_uuid=project_uuid,
                    user_uuid=remote_user_uuid,
                    role_name=target_role,
                )
                removed_users.append(username)
                logger.info(
                    "Removed user %s from Waldur B project %s (role %s)",
                    username, project_uuid, target_role,
                )
            except Exception:
                logger.exception("Failed to remove user %s from Waldur B", username)

        return removed_users

    def _fetch_b_side_roles(self, project_uuid: UUID) -> dict[str, str]:
        """Return a mapping of remote-user-UUID → current role on Waldur B."""
        try:
            project_users = self.client.list_project_users(project_uuid)
        except Exception:
            logger.exception(
                "Failed to list users for Waldur B project %s", project_uuid,
            )
            return {}
        roles: dict[str, str] = {}
        for project_user in project_users:
            user_uuid = getattr(project_user, "user_uuid", None)
            role_name = getattr(project_user, "role_name", None)
            if (
                user_uuid
                and role_name
                and not isinstance(user_uuid, type(UNSET))
                and not isinstance(role_name, type(UNSET))
            ):
                roles[str(user_uuid)] = role_name
        return roles

    def reconcile_existing_user_roles(
        self,
        waldur_resource: WaldurResource,
        existing_users: set[str],
        user_roles: dict,
        user_cuids: dict,
    ) -> None:
        """Reconcile B-side project roles for users present on both A and B.

        When a user already exists on B but their A-side role has changed,
        update B's role grant to match.
        """
        if not user_roles:
            return

        project_uuid = self._get_resource_project_uuid(waldur_resource.backend_id)
        if not project_uuid:
            return

        b_roles_by_uuid = self._fetch_b_side_roles(project_uuid)

        for username in existing_users:
            source_role = user_roles.get(username)
            if not source_role:
                continue
            expected_role = self._map_role(source_role)

            identity = user_cuids.get(username, username)
            remote_user_uuid = self._resolve_remote_user(identity)
            if not remote_user_uuid:
                continue

            current_role = b_roles_by_uuid.get(str(remote_user_uuid))
            if current_role is None or current_role == expected_role:
                continue

            logger.info(
                "Updating role for user %s on Waldur B project %s: %s -> %s",
                username, project_uuid, current_role, expected_role,
            )
            try:
                self.client.remove_user_from_project(
                    project_uuid=project_uuid,
                    user_uuid=remote_user_uuid,
                    role_name=current_role,
                )
            except BackendError:
                logger.exception(
                    "Failed to revoke old role %s for user %s on Waldur B project %s",
                    current_role, username, project_uuid,
                )
                continue
            try:
                self.client.add_user_to_project(
                    project_uuid=project_uuid,
                    user_uuid=remote_user_uuid,
                    role_name=expected_role,
                )
            except BackendError:
                logger.exception(
                    "Half-applied role update for user %s on Waldur B project %s: "
                    "old role %s revoked but new role %s could not be granted",
                    username, project_uuid, current_role, expected_role,
                )

    def _get_resource_project_uuid(self, resource_backend_id: str) -> UUID | None:
        """Get the project UUID for a resource on Waldur B."""
        try:
            resource = self.client.get_marketplace_resource(UUID(resource_backend_id))
            project_uuid = resource.project_uuid
            if not isinstance(project_uuid, type(UNSET)):
                return project_uuid
        except Exception:
            logger.exception(
                "Failed to get project UUID for resource %s", resource_backend_id
            )
        return None

    # --- Offering User Username Sync ---

    def sync_offering_user_usernames(
        self,
        waldur_a_offering_uuid: str,
        waldur_rest_client: AuthenticatedClient,
    ) -> bool:
        """Pull offering user usernames from Waldur B and update on Waldur A.

        Lists offering users on Waldur B for the target offering, matches them
        to Waldur A offering users by resolving user identity, and updates the
        Waldur A offering user username when it differs from the Waldur B value.

        For offering users in CREATING state on Waldur A, setting the username
        auto-transitions them to OK in Mastermind.

        Args:
            waldur_a_offering_uuid: UUID of the offering on Waldur A.
            waldur_rest_client: Authenticated client for the Waldur A API.

        Returns:
            True if any offering user usernames were updated.
        """
        from waldur_api_client.api.marketplace_offering_users import (  # noqa: PLC0415
            marketplace_offering_users_list,
            marketplace_offering_users_partial_update,
        )
        from waldur_api_client.models.offering_user_state import (  # noqa: PLC0415
            OfferingUserState,
        )
        from waldur_api_client.models.patched_offering_user_request import (  # noqa: PLC0415
            PatchedOfferingUserRequest,
        )

        try:
            # 1. Fetch Waldur B offering users with assigned usernames (OK state)
            waldur_b_offering_users = self.client.list_offering_users(
                offering_uuid=self.target_offering_uuid,
                state=[OfferingUserState.OK],
            )
            if not waldur_b_offering_users:
                logger.debug("No OK offering users found on Waldur B")
                return False

            # 2. Build map: user_username -> offering username on Waldur B.
            #    user_username is the common identity attribute shared across
            #    Waldur instances (user_uuid differs between instances).
            b_user_username_to_offering_username: dict[str, str] = {}
            for ou in waldur_b_offering_users:
                user_username = ou.user_username
                username = ou.username
                if (
                    not isinstance(user_username, type(UNSET))
                    and user_username
                    and not isinstance(username, type(UNSET))
                    and username
                ):
                    b_user_username_to_offering_username[user_username] = username

            if not b_user_username_to_offering_username:
                return False

            # 3. Fetch Waldur A offering users that may need username sync
            waldur_a_offering_users = marketplace_offering_users_list.sync_all(
                client=waldur_rest_client,
                offering_uuid=[UUID(waldur_a_offering_uuid)],
                state=[
                    OfferingUserState.OK,
                    OfferingUserState.CREATING,
                    OfferingUserState.REQUESTED,
                ],
                is_restricted=False,
            )

            # 4. Match by user_username and update offering username on A
            changed = False
            for a_ou in waldur_a_offering_users:
                a_user_username = a_ou.user_username
                if isinstance(a_user_username, type(UNSET)) or not a_user_username:
                    continue

                # Look up the offering username Waldur B assigned
                b_username = b_user_username_to_offering_username.get(
                    a_user_username
                )
                if not b_username:
                    continue

                # Update Waldur A offering user if username differs
                current = a_ou.username
                if isinstance(current, type(UNSET)):
                    current = None
                if current == b_username:
                    continue

                logger.info(
                    "Syncing offering user %s username from Waldur B: %s -> %s",
                    a_ou.uuid,
                    current,
                    b_username,
                )
                marketplace_offering_users_partial_update.sync(
                    uuid=a_ou.uuid,
                    client=waldur_rest_client,
                    body=PatchedOfferingUserRequest(username=b_username),
                )
                changed = True

            return changed

        except Exception:
            logger.exception("Failed to sync offering user usernames from Waldur B")
            return False

    # --- End Date Sync ---

    def _decide_end_date_sync_direction(  # noqa: PLR0911  one return per decision branch
        self,
        a_end_date: datetime.date | None,
        b_end_date: datetime.date | None,
        a_updated_at: datetime.datetime | None,
        b_updated_at: datetime.datetime | None,
    ) -> bool | None:
        """Decide which side wins an end_date sync per ``end_date_sync_direction``.

        Shared by resource and project end_date sync so both honour the same
        ``disabled`` / ``a_to_b`` / ``b_to_a`` / ``bidirectional`` semantics.

        Returns:
            ``True`` if Waldur A wins (push A->B), ``False`` if Waldur B wins
            (push B->A), or ``None`` if there is nothing to do (disabled, equal
            end_dates, or bidirectional without enough timestamp information).
        """
        if self.end_date_sync_direction == EndDateSyncDirection.DISABLED:
            return None

        # Short-circuit: same end_date on both sides -> nothing to do
        if a_end_date == b_end_date:
            return None

        if self.end_date_sync_direction == EndDateSyncDirection.A_TO_B:
            return True
        if self.end_date_sync_direction == EndDateSyncDirection.B_TO_A:
            return False

        # bidirectional -- last-update-wins via timestamps.
        if a_updated_at is not None and b_updated_at is not None:
            if a_updated_at > b_updated_at:
                return True
            if b_updated_at > a_updated_at:
                return False
            # Equal timestamps, different dates -- no-op.
            return None
        if a_updated_at is not None:
            # Only A has a timestamp -> A wins.
            return True
        if b_updated_at is not None:
            # Only B has a timestamp -> B wins.
            return False
        # Neither side has a timestamp -> no information to decide direction.
        return None

    def sync_resource_end_date(
        self,
        waldur_resource: WaldurResource,
        waldur_rest_client: AuthenticatedClient,
    ) -> None:
        """Sync end_date between Waldur A and Waldur B.

        Behavior depends on ``end_date_sync_direction`` setting:
        - ``"bidirectional"`` (default): last-update-wins based on timestamps.
        - ``"a_to_b"``: A is source of truth, always pushes A's end_date to B.
        - ``"b_to_a"``: B is source of truth, always pushes B's end_date to A.
        - ``"disabled"``: no end_date sync at all.

        Short-circuits if both end_dates are already equal (prevents
        infinite sync loops).

        Args:
            waldur_resource: Resource from Waldur A (source).
            waldur_rest_client: Authenticated client for Waldur A API.
        """
        try:
            if self.end_date_sync_direction == EndDateSyncDirection.DISABLED:
                return

            backend_id = waldur_resource.backend_id
            if not backend_id:
                return

            # Extract A's end_date and timestamp
            a_end_date = waldur_resource.end_date or None
            a_updated_at = waldur_resource.end_date_updated_at or None

            # Fetch B resource
            b_resource = self.client.get_marketplace_resource(UUID(backend_id))
            b_end_date = b_resource.end_date or None
            b_updated_at = b_resource.end_date_updated_at or None

            a_wins = self._decide_end_date_sync_direction(
                a_end_date, b_end_date, a_updated_at, b_updated_at
            )
            if a_wins is None:
                return

            # Extract user who requested the end_date change
            a_requested_by = waldur_resource.end_date_requested_by or None
            b_requested_by = b_resource.end_date_requested_by or None

            if a_wins:
                logger.info(
                    "Syncing end_date from Waldur A to B for resource %s: %s (requested by: %s)",
                    backend_id,
                    a_end_date,
                    a_requested_by,
                )
                self.client.set_resource_end_date(UUID(backend_id), a_end_date)
            else:
                logger.info(
                    "Syncing end_date from Waldur B to A for resource %s: %s (requested by: %s)",
                    waldur_resource.uuid,
                    b_end_date,
                    b_requested_by,
                )
                marketplace_provider_resources_set_end_date.sync_detailed(
                    uuid=waldur_resource.uuid,
                    client=waldur_rest_client,
                    body=ResourceEndDateRequest(end_date=b_end_date),
                )
        except UnexpectedStatus as e:
            logger.warning(
                "Could not sync end_date for resource %s (status %s): %s",
                getattr(waldur_resource, "backend_id", "unknown"),
                e.status_code,
                e,
            )

    def sync_project_end_date(
        self,
        waldur_resource: WaldurResource,
        waldur_rest_client: AuthenticatedClient,
        source_project: Project | None = None,
    ) -> None:
        """Sync the project's end_date between Waldur A and Waldur B.

        Uses the same ``end_date_sync_direction`` semantics as
        ``sync_resource_end_date`` (via ``_decide_end_date_sync_direction``).

        Args:
            waldur_resource: Resource from Waldur A carrying ``project_end_date``.
            waldur_rest_client: Authenticated client for the Waldur A API
                (used to write back to A in the B-to-A direction).
            source_project: The Waldur A project pre-fetched by core (see
                ``requires_source_project``); carries ``end_date_updated_at``
                for the bidirectional last-update-wins comparison.
        """
        try:
            if self.end_date_sync_direction == EndDateSyncDirection.DISABLED:
                return

            project_uuid = waldur_resource.project_uuid
            customer_uuid = waldur_resource.customer_uuid
            if not project_uuid or not customer_uuid:
                return

            a_end_date = waldur_resource.project_end_date or None
            backend_id = f"{customer_uuid}_{project_uuid}"
            b_project = self.client.get_project_by_backend_id(backend_id)
            if not b_project:
                return
            b_end_date = b_project.end_date or None
            b_updated_at = b_project.end_date_updated_at or None

            # The resource does not carry the project end_date timestamp, so for
            # bidirectional we read it from the core-fetched source project
            a_updated_at = None
            if (
                self.end_date_sync_direction == EndDateSyncDirection.BIDIRECTIONAL
                and source_project is not None
            ):
                a_updated_at = source_project.end_date_updated_at or None

            a_wins = self._decide_end_date_sync_direction(
                a_end_date, b_end_date, a_updated_at, b_updated_at
            )
            if a_wins is None:
                return

            if a_wins:
                logger.info(
                    "Syncing project end_date from Waldur A to B for project %s: %s",
                    backend_id,
                    a_end_date,
                )
                self.client.set_project_end_date(UUID(str(b_project.uuid)), a_end_date)
            else:
                logger.info(
                    "Syncing project end_date from Waldur B to A for project %s: %s",
                    project_uuid,
                    b_end_date,
                )
                projects_partial_update.sync_detailed(
                    uuid=UUID(str(project_uuid)),
                    client=waldur_rest_client,
                    body=PatchedProjectRequest(end_date=b_end_date),
                )
        except UnexpectedStatus as e:
            logger.warning(
                "Could not sync project end_date for resource %s (status %s): %s",
                getattr(waldur_resource, "backend_id", "unknown"),
                e.status_code,
                e,
            )

    # --- Target Event Subscriptions ---

    def expects_target_event_subscriptions(self) -> bool:
        """Target STOMP on Waldur B is opened only when ``target_stomp_enabled``."""
        return bool(self.backend_settings.get("target_stomp_enabled"))

    def setup_target_event_subscriptions(
        self,
        source_offering: Offering,
        user_agent: str = "",
        global_proxy: str = "",
    ) -> list:
        """Set up STOMP subscriptions to events on Waldur B.

        When target_stomp_enabled is True, subscribes to:
        - ORDER events: updates source orders on Waldur A when target orders complete.
        - OFFERING_USER events: syncs usernames from Waldur B to A when offering
          users are created or updated with a username.

        Args:
            source_offering: The source Waldur offering (Waldur A).
            user_agent: User agent string for API calls.
            global_proxy: Optional proxy configuration.

        Returns:
            List of StompConsumer tuples for lifecycle management.
        """
        if not self.backend_settings.get("target_stomp_enabled"):
            return []

        try:
            # Lazy imports: common.utils eagerly loads backend entry points
            # via entry_point.load(), which re-imports this module. Importing
            # anything that transitively touches common.utils at module level
            # causes a circular import when this plugin is loaded first.
            from waldur_site_agent.common.agent_identity_management import (  # noqa: PLC0415
                AgentIdentityManager,
            )
            from waldur_site_agent.common.structures import Offering  # noqa: PLC0415
            from waldur_site_agent.common.utils import get_client  # noqa: PLC0415
            from waldur_site_agent.event_processing.utils import (  # noqa: PLC0415
                _setup_unified_stomp_connection,
            )

            from waldur_site_agent_waldur.target_event_handler import (  # noqa: PLC0415
                make_target_offering_user_handler,
                make_target_order_handler,
                make_target_resource_end_date_handler,
            )

            target_api_url = self.backend_settings["target_api_url"]
            target_api_token = self.backend_settings["target_api_token"]

            # Create synthetic Offering for Waldur B to set up STOMP connection
            target_offering = Offering(
                name=f"Target: {source_offering.name}",
                waldur_api_url=target_api_url
                if target_api_url.endswith("/")
                else target_api_url + "/",
                waldur_api_token=target_api_token,
                waldur_offering_uuid=self.target_offering_uuid,
                backend_type="waldur",
                stomp_enabled=True,
                # Copy STOMP WebSocket settings from source if available
                stomp_ws_host=getattr(source_offering, "stomp_ws_host", None),
                stomp_ws_port=getattr(source_offering, "stomp_ws_port", None),
                stomp_ws_path=getattr(source_offering, "stomp_ws_path", None),
                websocket_use_tls=getattr(source_offering, "websocket_use_tls", True),
            )
            # The config loader sets this on configured offerings; a synthetic one
            # must carry it too, or clients built from it bypass the proxy.
            target_offering._global_proxy = global_proxy

            # Register agent identity on Waldur B
            target_client = get_client(
                target_offering.api_url,
                target_offering.api_token,
                user_agent,
                verify_ssl=target_offering.verify_ssl,
                proxy=global_proxy,
            )
            agent_identity_manager = AgentIdentityManager(
                target_offering, target_client
            )
            identity_name = f"agent-{target_offering.uuid}"
            try:
                agent_identity = agent_identity_manager.register_identity(identity_name)
            except Exception:
                logger.exception(
                    "Failed to register agent identity on Waldur B for target STOMP"
                )
                return []

            # Unified: ONE queue on Waldur B receives ORDER, OFFERING_USER and
            # RESOURCE, routed to their distinct target handlers by payload
            # object_type (replacing the former three per-type connections).
            target_handlers = {
                ObservableObjectTypeEnum.ORDER.value: make_target_order_handler(
                    source_offering
                ),
                ObservableObjectTypeEnum.OFFERING_USER.value: (
                    make_target_offering_user_handler(source_offering, self)
                ),
                ObservableObjectTypeEnum.RESOURCE.value: (
                    make_target_resource_end_date_handler(source_offering, self)
                ),
            }

            def target_router(
                frame: stomp.utils.Frame,
                offering: Offering,
                agent: str,
                expose_backend_error_details: bool = True,
            ) -> None:
                try:
                    payload = json.loads(frame.body)
                except (ValueError, TypeError):
                    logger.exception("Dropping non-JSON target STOMP message")
                    return
                handler = target_handlers.get(payload.get("object_type"))
                if handler is None:
                    # An unrouted message is acked and gone, so say so loudly.
                    logger.warning(
                        "No target handler for object_type %s, dropping",
                        payload.get("object_type"),
                    )
                    return
                handler(frame, offering, agent, expose_backend_error_details)

            consumer = _setup_unified_stomp_connection(
                target_offering,
                agent_identity,
                agent_identity_manager,
                user_agent,
                [
                    ObservableObjectTypeEnum.ORDER,
                    ObservableObjectTypeEnum.OFFERING_USER,
                    ObservableObjectTypeEnum.RESOURCE,
                ],
                global_proxy,
                on_message_callback=target_router,
            )
            if consumer is None:
                logger.error(
                    "Failed to set up target STOMP subscription for %s",
                    source_offering.name,
                )
                return []

            connection, unified_queue, _ = consumer
            logger.info(
                "Target STOMP subscription active for %s -> %s (queue %s)",
                source_offering.name,
                target_offering.name,
                unified_queue.queue_name,
            )
            return [(connection, unified_queue, target_offering)]

        except Exception:
            logger.exception(
                "Failed to set up target event subscriptions for %s",
                source_offering.name,
            )
            return []

    # --- Resource Listing ---

    def list_resources(self) -> list[BackendResourceInfo]:
        """List the live resources on Waldur B that belong to a Waldur A project.

        A project on Waldur B names its Waldur A project in ``backend_id`` (see
        ``_pre_create_resource``). A resource of any other project is left out:
        nothing says which Waldur A project it would go to.
        """
        project_backend_ids = self.client.list_project_backend_ids(
            UUID(self.target_customer_uuid)
        )
        resources = []
        for resource in self.client.list_resources():
            try:
                waldur_b_project_uuid = UUID(resource.organization)
            except ValueError:
                waldur_b_project_uuid = None
            backend_id = (
                project_backend_ids.get(waldur_b_project_uuid, "")
                if waldur_b_project_uuid is not None
                else ""
            )
            source_project_uuid = _source_project_uuid(backend_id)
            if source_project_uuid is None:
                logger.info(
                    "Skipping resource %s: its project %s on Waldur B is not linked to a "
                    "Waldur A project",
                    resource.name,
                    resource.organization or "<missing>",
                )
                continue
            resources.append(
                BackendResourceInfo(
                    backend_id=resource.name,
                    parent_id=resource.organization,
                    project_uuid=source_project_uuid,
                )
            )
        return resources
