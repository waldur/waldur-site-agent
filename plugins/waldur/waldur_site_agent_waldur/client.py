"""Waldur API client for Waldur-to-Waldur federation.

Wraps waldur_api_client.AuthenticatedClient to communicate with the target
Waldur B instance. Implements BaseClient abstract methods by delegating to
the generated API functions.
"""

from __future__ import annotations

import datetime
import logging
import time
from http import HTTPStatus
from typing import Literal
from uuid import UUID

from waldur_api_client.api.marketplace_orders import marketplace_orders_list
from waldur_api_client.api.marketplace_resources import (
    marketplace_resources_list,
    marketplace_resources_retrieve,
    marketplace_resources_set_end_date,
    marketplace_resources_team_list,
    marketplace_resources_terminate,
    marketplace_resources_update_limits,
)
from waldur_api_client.api.projects import projects_list, projects_partial_update
from waldur_api_client.api.roles import roles_list
from waldur_api_client.api.science_sub_domains import science_sub_domains_list
from waldur_api_client.api.version import version_retrieve
from waldur_api_client.client import AuthenticatedClient
from waldur_api_client.errors import UnexpectedStatus
from waldur_api_client.models.component_usage import ComponentUsage
from waldur_api_client.models.component_user_usage import ComponentUserUsage
from waldur_api_client.models.generic_order_attributes import GenericOrderAttributes
from waldur_api_client.models.oecd_fos_2007_code_enum import OecdFos2007CodeEnum
from waldur_api_client.models.offering_user_state import OfferingUserState
from waldur_api_client.models.order_create_request import OrderCreateRequest
from waldur_api_client.models.order_create_request_limits import (
    OrderCreateRequestLimits,
)
from waldur_api_client.models.order_details import OrderDetails
from waldur_api_client.models.order_state import OrderState
from waldur_api_client.models.patched_project_request import PatchedProjectRequest
from waldur_api_client.models.project import Project
from waldur_api_client.models.project_field_enum import ProjectFieldEnum
from waldur_api_client.models.project_request import ProjectRequest
from waldur_api_client.models.remote_eduteams_request_request import (
    RemoteEduteamsRequestRequest,
)
from waldur_api_client.models.request_types import RequestTypes
from waldur_api_client.models.resource import Resource
from waldur_api_client.models.resource_end_date_request import ResourceEndDateRequest
from waldur_api_client.models.resource_field_enum import ResourceFieldEnum
from waldur_api_client.models.resource_state import ResourceState
from waldur_api_client.models.resource_terminate_request import ResourceTerminateRequest
from waldur_api_client.models.resource_update_limits_request import (
    ResourceUpdateLimitsRequest,
)
from waldur_api_client.models.resource_update_limits_request_limits import (
    ResourceUpdateLimitsRequestLimits,
)
from waldur_api_client.models.role_details_field_enum import RoleDetailsFieldEnum
from waldur_api_client.models.role_type import RoleType
from waldur_api_client.models.user import User
from waldur_api_client.models.user_field_enum import UserFieldEnum
from waldur_api_client.models.user_role_create_request import UserRoleCreateRequest
from waldur_api_client.models.user_role_delete_request import UserRoleDeleteRequest
from waldur_api_client.types import UNSET, Unset
from waldur_site_agent.backend.clients import BaseClient
from waldur_site_agent.backend.exceptions import BackendError
from waldur_site_agent.backend.structures import Association, ClientResource
from waldur_site_agent.common import static_token_prefix

from waldur_site_agent_waldur.privileged_accounts import (
    IdentityBridgePrivilegedAccountError,
    is_privileged_account_refusal,
)

logger = logging.getLogger(__name__)

# Terminal order states
TERMINAL_ORDER_STATES = {
    OrderState.DONE,
    OrderState.ERRED,
    OrderState.CANCELED,
    OrderState.REJECTED,
}

IN_FLIGHT_ORDER_STATES = [
    OrderState.PENDING_CONSUMER,
    OrderState.PENDING_PROJECT,
    OrderState.PENDING_PROVIDER,
    OrderState.PENDING_START_DATE,
    OrderState.EXECUTING,
]

# Resources in place on Waldur B: neither still being created nor on their way out.
LIVE_RESOURCE_STATES = [
    ResourceState.OK,
    ResourceState.ERRED,
    ResourceState.UPDATING,
]

# Default role name for project members (used to look up role UUID)
DEFAULT_PROJECT_ROLE_NAME = "PROJECT.ADMIN"


class WaldurClient(BaseClient):
    """Client for communicating with target Waldur B via waldur_api_client."""

    def __init__(
        self,
        api_url: str,
        api_token: str,
        offering_uuid: str,
    ) -> None:
        """Create the API client for the target Waldur B offering."""
        super().__init__()
        self.api_url = api_url.rstrip("/")
        self.offering_uuid = offering_uuid
        # Strip /api suffix for AuthenticatedClient base_url —
        # the SDK prepends /api/ to all endpoint paths.
        base_url = self.api_url.removesuffix("/api")
        self.base_url = base_url
        self._api_client = AuthenticatedClient(
            base_url=base_url,
            token=api_token,
            prefix=static_token_prefix(api_token),
        )
        self._role_uuid_cache: dict[str, str] = {}
        # Per-cycle cache of the Waldur B project keyed by backend_id, to avoid
        # re-fetching the same project for resources that share it.
        self._project_cache: dict[str, Project | None] = {}

    def _get_role_uuid(self, role_name: str = DEFAULT_PROJECT_ROLE_NAME) -> str:
        """Look up a project role UUID by its exact name on Waldur B, with caching."""
        if role_name in self._role_uuid_cache:
            return self._role_uuid_cache[role_name]

        # The name filter matches substrings, and role names are unique only within
        # a scope type. Waldur before 8.1.0 ignores the content_type filter.
        candidates = roles_list.sync_all(
            client=self._api_client,
            name=role_name,
            content_type=RoleType.PROJECT.value,
            field=[
                RoleDetailsFieldEnum.UUID,
                RoleDetailsFieldEnum.NAME,
                RoleDetailsFieldEnum.CONTENT_TYPE,
            ],
        )
        roles = [
            role
            for role in candidates
            if role.name == role_name and role.content_type == RoleType.PROJECT
        ]
        if not roles:
            msg = f"Role {role_name} not found on Waldur B"
            raise ValueError(msg)
        role_uuid = str(roles[0].uuid)
        self._role_uuid_cache[role_name] = role_uuid
        return role_uuid

    # --- Marketplace Order Operations ---

    def _get_offering_plan_url(self) -> str | None:
        """Get the URL of the first plan for the configured offering.

        The plan URL for order creation uses the format:
        /api/marketplace-public-offerings/{offering_uuid}/plans/{plan_uuid}/

        Returns:
            Plan URL or None if no plans found.
        """
        if hasattr(self, "_cached_plan_url"):
            return self._cached_plan_url

        try:
            offering_hex = self._normalize_uuid(self.offering_uuid)
            response = self._api_client.get_httpx_client().get(
                f"/api/marketplace-public-offerings/{offering_hex}/plans/",
            )
            if response.status_code == HTTPStatus.OK:
                plans = response.json()
                if plans:
                    self._cached_plan_url: str | None = plans[0].get("url")
                    return self._cached_plan_url
        except Exception:
            logger.debug("Failed to fetch plans for offering %s", self.offering_uuid)

        self._cached_plan_url = None
        return None

    def create_marketplace_order(
        self,
        project_url: str,
        offering_url: str,
        limits: dict[str, int],
        attributes: dict | None = None,
    ) -> OrderDetails:
        """Create a marketplace order on Waldur B.

        Args:
            project_url: URL of the project on Waldur B.
            offering_url: URL of the offering on Waldur B.
            limits: Component limits for the order.
            attributes: Optional order attributes.

        Returns:
            OrderDetails from the created order.
        """
        from waldur_api_client.api.marketplace_orders import (  # noqa: PLC0415
            marketplace_orders_create,
        )

        order_limits = OrderCreateRequestLimits()
        for key, value in limits.items():
            order_limits[key] = value

        order_attrs = GenericOrderAttributes()
        if attributes:
            for key, value in attributes.items():
                order_attrs[key] = value

        plan_url = self._get_offering_plan_url()

        body = OrderCreateRequest(
            offering=offering_url,
            project=project_url,
            plan=plan_url,
            limits=order_limits,
            attributes=order_attrs,
        )

        return marketplace_orders_create.sync(
            client=self._api_client,
            body=body,
        )

    def create_update_order(
        self,
        resource_uuid: UUID,
        limits: dict[str, int],
    ) -> UUID:
        """Create an update limits order on Waldur B.

        Returns:
            Order UUID.
        """
        request_limits = ResourceUpdateLimitsRequestLimits()
        for key, value in limits.items():
            request_limits[key] = value

        body = ResourceUpdateLimitsRequest(limits=request_limits)
        result = marketplace_resources_update_limits.sync(
            uuid=resource_uuid,
            client=self._api_client,
            body=body,
        )
        return result.order_uuid

    def create_terminate_order(self, resource_uuid: UUID) -> UUID:
        """Create a termination order on Waldur B.

        Returns:
            Order UUID.
        """
        body = ResourceTerminateRequest()
        result = marketplace_resources_terminate.sync(
            uuid=resource_uuid,
            client=self._api_client,
            body=body,
        )
        return result.order_uuid

    def get_in_flight_order(
        self, resource_uuid: UUID, type_: RequestTypes
    ) -> OrderDetails | None:
        """Return a non-terminal order of the given type for a resource on Waldur B."""
        orders = marketplace_orders_list.sync_all(
            client=self._api_client,
            resource_uuid=resource_uuid,
            type_=[type_],
            state=IN_FLIGHT_ORDER_STATES,
        )
        if not orders:
            return None
        if len(orders) > 1:
            logger.warning(
                "Multiple in-flight %s orders for resource %s on Waldur B, using %s",
                type_,
                resource_uuid,
                orders[0].uuid,
            )
        return orders[0]

    def get_order(self, order_uuid: UUID) -> OrderDetails:
        """Retrieve order details from Waldur B."""
        from waldur_api_client.api.marketplace_orders import (  # noqa: PLC0415
            marketplace_orders_retrieve,
        )

        return marketplace_orders_retrieve.sync(
            uuid=order_uuid,
            client=self._api_client,
        )

    def list_marketplace_orders(
        self,
        offering_uuid: UUID | None = None,
        page_size: int | None = None,
        state: list[OrderState] | None = None,
    ) -> list[OrderDetails]:
        """List marketplace orders on Waldur B, optionally filtered by offering.

        Returns every order, or only the first page when ``page_size`` is given.
        """
        offering_filter = offering_uuid if offering_uuid is not None else UNSET
        state_filter = state if state is not None else UNSET
        if page_size is not None:
            return marketplace_orders_list.sync(
                client=self._api_client,
                offering_uuid=offering_filter,
                page_size=page_size,
                state=state_filter,
            )
        return marketplace_orders_list.sync_all(
            client=self._api_client,
            offering_uuid=offering_filter,
            state=state_filter,
        )

    def poll_order_completion(
        self,
        order_uuid: UUID,
        timeout: int = 300,
        interval: int = 5,
    ) -> OrderDetails:
        """Poll until order reaches a terminal state.

        Args:
            order_uuid: UUID of the order to poll.
            timeout: Maximum seconds to wait.
            interval: Seconds between polls.

        Returns:
            Final OrderDetails.

        Raises:
            BackendError: If order times out, errors, or is canceled.
        """
        deadline = time.monotonic() + timeout

        while time.monotonic() < deadline:
            order = self.get_order(order_uuid)
            state = order.state if not isinstance(order.state, type(UNSET)) else None

            if state in TERMINAL_ORDER_STATES:
                if state == OrderState.DONE:
                    return order
                msg = (
                    f"Order {order_uuid} reached terminal state: {state}. "
                    f"Error: {getattr(order, 'error_message', '')}"
                )
                raise BackendError(msg)

            logger.debug("Order %s state: %s, waiting...", order_uuid, state)
            time.sleep(interval)

        msg = f"Order {order_uuid} timed out after {timeout}s"
        raise BackendError(msg)

    # --- Resource Operations ---

    def get_marketplace_resource(
        self,
        resource_uuid: UUID,
        field: list[ResourceFieldEnum] | None = None,
    ) -> Resource:
        """Retrieve a marketplace resource by UUID from Waldur B.

        Args:
            resource_uuid: UUID of the resource to retrieve.
            field: Optional list of ResourceFieldEnum values to limit
                the response to specific fields.
        """
        return marketplace_resources_retrieve.sync(
            uuid=resource_uuid,
            client=self._api_client,
            field=field if field is not None else UNSET,
        )

    def list_marketplace_resources(
        self,
        offering_uuid: UUID | None = None,
        page_size: int | None = None,
        states: list[ResourceState] | None = None,
    ) -> list[Resource]:
        """List marketplace resources on Waldur B, optionally filtered by offering and state.

        Waldur returns terminated resources too unless ``states`` leaves them out.

        Returns every resource, or only the first page when ``page_size`` is given.
        """
        offering_filter = [offering_uuid] if offering_uuid is not None else UNSET
        state_filter = states if states is not None else UNSET
        if page_size is not None:
            return marketplace_resources_list.sync(
                client=self._api_client,
                offering_uuid=offering_filter,
                state=state_filter,
                page_size=page_size,
            )
        return marketplace_resources_list.sync_all(
            client=self._api_client,
            offering_uuid=offering_filter,
            state=state_filter,
        )

    def set_resource_end_date(
        self, resource_uuid: UUID, end_date: datetime.date | None
    ) -> None:
        """Set end_date on a resource on Waldur B via the consumer set_end_date endpoint."""
        marketplace_resources_set_end_date.sync_detailed(
            uuid=resource_uuid,
            client=self._api_client,
            body=ResourceEndDateRequest(end_date=end_date),
        )

    def get_resource_team(self, resource_uuid: UUID) -> list:
        """Get the team (users) associated with a resource on Waldur B.

        The endpoint is not paginated: one request returns the whole team.
        """
        return marketplace_resources_team_list.sync(
            uuid=resource_uuid,
            client=self._api_client,
        )

    # --- Project Operations ---

    def _invalidate_project_caches(self) -> None:
        """Drop the per-cycle Waldur B project cache after a project mutation.

        Called after create/update so resources processed later in the cycle
        re-read the project's current state instead of a stale cached copy.
        """
        self._project_cache.clear()

    def list_project_backend_ids(self, customer_uuid: UUID) -> dict[UUID, str]:
        """Map the projects of an organization on Waldur B to their backend_id."""
        projects = projects_list.sync_all(
            client=self._api_client,
            customer=[customer_uuid],
            field=[ProjectFieldEnum.UUID, ProjectFieldEnum.BACKEND_ID],
        )
        return {
            project.uuid: project.backend_id or "" for project in projects if project.uuid
        }

    def _fetch_b_project(self, backend_id: str) -> Project | None:
        """Fetch the Waldur B project by backend_id, cached for the cycle."""
        if backend_id in self._project_cache:
            return self._project_cache[backend_id]
        projects = projects_list.sync(
            client=self._api_client,
            backend_id=backend_id,
            field=[
                ProjectFieldEnum.UUID,
                ProjectFieldEnum.URL,
                ProjectFieldEnum.NAME,
                ProjectFieldEnum.DESCRIPTION,
                ProjectFieldEnum.OECD_FOS_2007_CODE,
                ProjectFieldEnum.IS_INDUSTRY,
                ProjectFieldEnum.SCIENCE_SUB_DOMAIN_CODE,
                ProjectFieldEnum.END_DATE,
                ProjectFieldEnum.END_DATE_UPDATED_AT,
            ],
        )
        result = projects[0] if projects else None
        self._project_cache[backend_id] = result
        return result

    def find_project_by_backend_id(self, backend_id: str) -> dict | None:
        """Find a project on Waldur B by its backend_id.

        Returns:
            Project dict with uuid/url/name/description/oecd_fos_2007_code/
            is_industry/science_sub_domain_code or None if not found.
        """
        try:
            project = self._fetch_b_project(backend_id)
        except Exception:
            logger.exception("Failed to find project by backend_id=%s", backend_id)
            return None
        if project is None:
            return None
        return {
            "uuid": str(project.uuid) if project.uuid else "",
            "url": project.url or "",
            "name": project.name or "",
            "description": project.description or "",
            "oecd_fos_2007_code": project.oecd_fos_2007_code or None,
            "is_industry": project.is_industry,
            "science_sub_domain_code": project.science_sub_domain_code or None,
        }

    def find_science_sub_domain_by_code(self, code: str) -> UUID | None:
        """Find a science sub-domain on Waldur B by its code (e.g. ``"1.1"``).

        Science sub-domains are defined per-instance, so they are matched by
        their ``code`` rather than UUID. The list endpoint has no code filter,
        so all definitions are fetched and matched locally.

        Returns:
            The sub-domain UUID on Waldur B, or None if no match is found.
        """
        try:
            sub_domains = science_sub_domains_list.sync_all(client=self._api_client)
        except UnexpectedStatus:
            logger.exception("Failed to find science sub-domain by code=%s", code)
            return None
        for sub_domain in sub_domains:
            if sub_domain.code == code:
                return sub_domain.uuid
        return None

    def create_project(
        self,
        customer_url: str,
        name: str,
        backend_id: str,
        description: str = "",
        end_date: datetime.date | None = None,
    ) -> dict:
        """Create a project on Waldur B.

        Returns:
            Dict with uuid and url of created project.
        """
        from waldur_api_client.api.projects import projects_create  # noqa: PLC0415

        body = ProjectRequest(
            name=name,
            customer=customer_url,
            backend_id=backend_id,
            description=description,
            end_date=end_date if end_date is not None else UNSET,
        )

        project = projects_create.sync(
            client=self._api_client,
            body=body,
        )
        self._invalidate_project_caches()

        return {
            "uuid": str(project.uuid) if project.uuid else "",
            "url": project.url or "",
            "name": project.name or "",
        }

    def update_project(
        self,
        project_uuid: str,
        description: str | Unset = UNSET,
        oecd_fos_2007_code: OecdFos2007CodeEnum | None | Unset = UNSET,
        is_industry: bool | Unset = UNSET,
        science_sub_domain: UUID | None | Unset = UNSET,
    ) -> dict:
        """Update project metadata on Waldur B.

        Fields left as ``UNSET`` are unchanged. For ``oecd_fos_2007_code`` and
        ``science_sub_domain`` an explicit ``None`` clears the value on B.

        Returns:
            Dict with uuid, url and name of the updated project.
        """
        body = PatchedProjectRequest(
            description=description,
            oecd_fos_2007_code=oecd_fos_2007_code,
            is_industry=is_industry,
            science_sub_domain=science_sub_domain,
        )

        project = projects_partial_update.sync(
            uuid=UUID(project_uuid),
            client=self._api_client,
            body=body,
        )
        self._invalidate_project_caches()

        return {
            "uuid": str(project.uuid) if project.uuid else "",
            "url": project.url or "",
            "name": project.name or "",
            "description": project.description or "",
        }

    def find_or_create_project(
        self,
        customer_url: str,
        name: str,
        backend_id: str,
        description: str = "",
        end_date: datetime.date | None = None,
    ) -> dict:
        """Find a project by backend_id, or create one if not found.

        If the project exists but the description differs, updates it.
        ``end_date`` is applied only when creating a new project; for existing
        projects the end_date is reconciled separately by project end_date sync.

        Returns:
            Dict with uuid and url of the project.
        """
        existing = self.find_project_by_backend_id(backend_id)
        if existing:
            logger.info("Found existing project with backend_id=%s", backend_id)
            if description and existing.get("description", "") != description:
                logger.info(
                    "Updating description for project %s (backend_id=%s)",
                    existing["uuid"],
                    backend_id,
                )
                return self.update_project(existing["uuid"], description)
            return existing

        logger.info("Creating new project %s with backend_id=%s", name, backend_id)
        return self.create_project(customer_url, name, backend_id, description, end_date)

    def get_project_by_backend_id(self, backend_id: str) -> Project | None:
        """Find a project on Waldur B by backend_id, including end_date fields.

        Returns the typed ``Project`` (with ``end_date`` and
        ``end_date_updated_at``) or None if not found.
        """
        return self._fetch_b_project(backend_id)

    def set_project_end_date(
        self, project_uuid: UUID, end_date: datetime.date | None
    ) -> None:
        """Set end_date on a project on Waldur B via partial update."""
        projects_partial_update.sync(
            uuid=project_uuid,
            client=self._api_client,
            body=PatchedProjectRequest(end_date=end_date),
        )
        self._invalidate_project_caches()

    # --- User Operations ---

    def add_user_to_project(
        self,
        project_uuid: UUID,
        user_uuid: UUID,
        role_name: str = DEFAULT_PROJECT_ROLE_NAME,
    ) -> None:
        """Add a user to a project on Waldur B."""
        from waldur_api_client.api.projects import projects_add_user  # noqa: PLC0415

        role_uuid = self._get_role_uuid(role_name)
        body = UserRoleCreateRequest(
            role=role_uuid,
            user=user_uuid,
        )

        projects_add_user.sync(
            uuid=project_uuid,
            client=self._api_client,
            body=body,
        )

    def remove_user_from_project(
        self,
        project_uuid: UUID,
        user_uuid: UUID,
        role_name: str = DEFAULT_PROJECT_ROLE_NAME,
    ) -> None:
        """Remove a user from a project on Waldur B."""
        from waldur_api_client.api.projects import projects_delete_user  # noqa: PLC0415

        role_uuid = self._get_role_uuid(role_name)
        body = UserRoleDeleteRequest(
            role=role_uuid,
            user=user_uuid,
        )

        projects_delete_user.sync_detailed(
            uuid=project_uuid,
            client=self._api_client,
            body=body,
        )

    def list_project_users(self, project_uuid: UUID) -> list:
        """List users of a project on Waldur B."""
        from waldur_api_client.api.projects import projects_list_users_list  # noqa: PLC0415

        return projects_list_users_list.sync_all(
            uuid=project_uuid,
            client=self._api_client,
        )

    def list_offering_users(
        self,
        offering_uuid: str,
        state: list[OfferingUserState] | None = None,
        is_restricted: bool = False,
    ) -> list:
        """List offering users on Waldur B for a given offering.

        Args:
            offering_uuid: UUID of the offering on Waldur B.
            state: Optional list of OfferingUserState values to filter by.
            is_restricted: Filter by restriction status.

        Returns:
            List of OfferingUser objects from Waldur B.
        """
        from waldur_api_client.api.marketplace_offering_users import (  # noqa: PLC0415
            marketplace_offering_users_list,
        )

        return marketplace_offering_users_list.sync_all(
            client=self._api_client,
            offering_uuid=[UUID(offering_uuid)],
            is_restricted=is_restricted,
            state=state or UNSET,
        )

    def resolve_user_by_cuid(self, cuid: str) -> UUID | None:
        """Resolve a user on Waldur B by eduTeams CUID.

        Returns:
            User UUID on Waldur B, or None if not found.
        """
        from waldur_api_client.api.remote_eduteams import remote_eduteams  # noqa: PLC0415

        try:
            result = remote_eduteams.sync(
                client=self._api_client,
                body=RemoteEduteamsRequestRequest(cuid=cuid),
            )
            return result.uuid
        except Exception:
            logger.exception("Failed to resolve user by CUID: %s", cuid)
            return None

    def resolve_user_via_identity_bridge(
        self, username: str, source: str, attributes: dict | None = None,
    ) -> UUID | None:
        """Resolve (or create) a user on Waldur B via the Identity Bridge API.

        POST /api/identity-bridge/ is idempotent: it creates the user if absent
        or returns the existing one.  The response always includes the user UUID.

        Args:
            username: CUID / username of the user.
            source: ISD source identifier (e.g. ``isd:efp``).
            attributes: Optional user profile attributes (email, first_name, etc.)
                to merge into the identity bridge payload.

        Returns:
            User UUID on Waldur B, or None on error.

        Raises:
            IdentityBridgePrivilegedAccountError: Waldur B refused the user
                because it is a staff, support or identity manager account
                and the caller is not staff. That is expected, so it is
                raised for the caller to report, not logged here.
        """
        try:
            payload: dict = {"username": username, "source": source}
            if attributes:
                # Filter out empty/None values and non-IB fields to avoid
                # "Fields not allowed by Identity Bridge configuration" errors.
                payload.update(
                    {k: v for k, v in attributes.items() if v not in (None, "", [])}
                )
            response = self._api_client.get_httpx_client().post(
                "/api/identity-bridge/",
                json=payload,
            )
            if is_privileged_account_refusal(response.status_code, response.text):
                # Re-raised past the generic handler below, which would swallow it.
                raise IdentityBridgePrivilegedAccountError(username)  # noqa: TRY301
            if response.status_code >= HTTPStatus.BAD_REQUEST:
                logger.error(
                    "Identity bridge error %s: %s (payload: %s)",
                    response.status_code, response.text, payload,
                )
            response.raise_for_status()
            data = response.json()
            uuid_str = data.get("uuid")
            if uuid_str:
                return UUID(str(uuid_str))
        except IdentityBridgePrivilegedAccountError:
            raise
        except Exception:
            logger.exception(
                "Failed to resolve user via identity bridge: %s", username
            )
        return None

    def resolve_user_by_field(
        self, value: str, field: Literal["email", "username"] = "email"
    ) -> UUID | None:
        """Resolve a user on Waldur B by email or username.

        Args:
            value: The value to search for.
            field: Either "email" or "username".

        Returns:
            User UUID on Waldur B, or None if not found or if several users
            share the email.
        """
        from waldur_api_client.api.users import users_list  # noqa: PLC0415

        try:
            users: list[User] | None
            if field == "email":
                # The email filter matches substrings.
                candidates = users_list.sync_all(
                    client=self._api_client,
                    email=value,
                    field=[UserFieldEnum.UUID, UserFieldEnum.EMAIL],
                )
                users = [
                    user
                    for user in candidates
                    if user.email and user.email.lower() == value.lower()
                ]
                if len(users) > 1:
                    logger.error(
                        "Not resolving email %s: %d users on Waldur B have it (%s)",
                        value,
                        len(users),
                        ", ".join(str(user.uuid) for user in users),
                    )
                    return None
            else:
                users = users_list.sync(client=self._api_client, username=value)
            if users:
                user = users[0]
                return user.uuid if not isinstance(user.uuid, type(UNSET)) else None
        except Exception:
            logger.exception("Failed to resolve user by %s=%s", field, value)
        return None

    # --- Component Usage Operations ---

    def get_component_usages(
        self,
        resource_uuid: UUID,
        billing_period: datetime.date | None = None,
    ) -> list[ComponentUsage]:
        """Get component usages for a resource on Waldur B.

        Args:
            resource_uuid: Resource UUID on Waldur B.
            billing_period: Optional billing period date to filter by.
        """
        from waldur_api_client.api.marketplace_component_usages import (  # noqa: PLC0415
            marketplace_component_usages_list,
        )
        from waldur_api_client.types import UNSET as _UNSET  # noqa: PLC0415

        return marketplace_component_usages_list.sync_all(
            client=self._api_client,
            resource_uuid=resource_uuid,
            billing_period=billing_period if billing_period is not None else _UNSET,
        )

    def get_component_user_usages(
        self,
        resource_uuid: UUID,
        billing_period: datetime.date | None = None,
    ) -> list[ComponentUserUsage]:
        """Get per-user component usages for a resource on Waldur B.

        Args:
            resource_uuid: Resource UUID on Waldur B.
            billing_period: Optional billing period date to filter by.
        """
        from waldur_api_client.api.marketplace_component_user_usages import (  # noqa: PLC0415
            marketplace_component_user_usages_list,
        )

        return marketplace_component_user_usages_list.sync_all(
            client=self._api_client,
            resource_uuid=resource_uuid,
            component_usage_billing_period=(
                billing_period if billing_period is not None else UNSET
            ),
        )

    # --- BaseClient Abstract Method Implementations ---

    def list_resources(self) -> list[ClientResource]:
        """List the live resources on Waldur B for the configured offering."""
        resources = self.list_marketplace_resources(
            offering_uuid=UUID(self.offering_uuid),
            states=LIVE_RESOURCE_STATES,
        )
        return [
            ClientResource(
                name=str(r.uuid) if not isinstance(r.uuid, type(UNSET)) else "",
                description=r.name if not isinstance(r.name, type(UNSET)) else "",
                organization=(
                    str(r.project_uuid) if not isinstance(r.project_uuid, type(UNSET)) else ""
                ),
            )
            for r in resources
        ]

    def get_resource(self, resource_id: str) -> ClientResource | None:
        """Get a resource by its UUID on Waldur B."""
        try:
            resource = self.get_marketplace_resource(UUID(resource_id))
            return ClientResource(
                name=str(resource.uuid) if not isinstance(resource.uuid, type(UNSET)) else "",
                description=resource.name if not isinstance(resource.name, type(UNSET)) else "",
                organization=str(resource.project_uuid)
                if not isinstance(resource.project_uuid, type(UNSET))
                else "",
            )
        except Exception:
            logger.debug("Resource %s not found on Waldur B", resource_id)
            return None

    def create_resource(
        self,
        name: str,
        description: str,
        organization: str,
        parent_name: str | None = None,
    ) -> str:
        """Create resource — handled by backend via marketplace orders."""
        del description, organization, parent_name
        return name

    def delete_resource(self, name: str) -> str:
        """Delete resource — handled by backend via terminate orders."""
        return name

    def set_resource_limits(
        self, resource_id: str, limits_dict: dict[str, int]
    ) -> str | None:
        """Set resource limits — handled by backend via update limits orders."""
        del resource_id, limits_dict
        return None

    def get_resource_limits(self, resource_id: str) -> dict[str, int]:
        """Get current resource limits from Waldur B."""
        try:
            resource = self.get_marketplace_resource(UUID(resource_id))
            limits = resource.limits
            if limits and not isinstance(limits, type(UNSET)):
                return dict(limits.additional_properties)
        except Exception:
            logger.exception("Failed to get resource limits for %s", resource_id)
        return {}

    def get_resource_user_limits(self, resource_id: str) -> dict[str, dict[str, int]]:
        """Per-user limits not supported in Waldur federation."""
        del resource_id
        return {}

    def set_resource_user_limits(
        self, resource_id: str, username: str, limits_dict: dict[str, int]
    ) -> str:
        """Per-user limits not supported in Waldur federation."""
        del resource_id, limits_dict
        return f"User limits not supported for {username}"

    def get_association(self, user: str, resource_id: str) -> Association | None:
        """Check if user is associated with resource on Waldur B.

        The 'user' here is a user UUID (string) on Waldur B,
        and 'resource_id' is the resource UUID on Waldur B.
        """
        try:
            resource = self.get_marketplace_resource(UUID(resource_id))
            project_uuid = resource.project_uuid
            if isinstance(project_uuid, type(UNSET)):
                return None

            users = self.list_project_users(project_uuid)
            for project_user in users:
                user_uuid = getattr(project_user, "uuid", None)
                if user_uuid and str(user_uuid) == user:
                    return Association(account=resource_id, user=user)
        except Exception:
            logger.debug(
                "Failed to check association for user %s on resource %s", user, resource_id
            )
        return None

    def create_association(
        self, username: str, resource_id: str, default_account: str | None = None
    ) -> str:
        """Create association — handled by backend user management."""
        del default_account
        return f"Association created for {username} in {resource_id}"

    def delete_association(self, username: str, resource_id: str) -> str:
        """Delete association — handled by backend user management."""
        return f"Association deleted for {username} from {resource_id}"

    def get_usage_report(
        self, resource_ids: list[str], timezone: str | None = None
    ) -> list:
        """Get raw usage data from Waldur B. Processing done by backend."""
        del timezone
        all_usages = []
        for resource_id in resource_ids:
            try:
                usages = self.get_component_usages(UUID(resource_id))
                all_usages.extend(usages)
            except Exception:
                logger.exception("Failed to get usage for resource %s", resource_id)
        return all_usages

    def list_resource_users(self, resource_id: str) -> list[str]:
        """List users associated with a resource on Waldur B."""
        try:
            team = self.get_resource_team(UUID(resource_id))
            usernames = []
            for member in team:
                username = getattr(member, "username", None)
                if username and not isinstance(username, type(UNSET)):
                    usernames.append(username)
            return usernames
        except Exception:
            logger.exception("Failed to list users for resource %s", resource_id)
            return []

    def create_linux_user_homedir(self, username: str, umask: str = "") -> str:
        """Not applicable for Waldur federation."""
        del username, umask
        return ""

    # --- Utility Methods ---

    @staticmethod
    def _normalize_uuid(value: str) -> str:
        """Normalize a UUID string to the hex format used in Waldur API URLs."""
        return UUID(value).hex

    def get_offering_url(self) -> str:
        """Get the API URL for the target offering."""
        offering_hex = self._normalize_uuid(self.offering_uuid)
        return f"{self.base_url}/api/marketplace-public-offerings/{offering_hex}/"

    def get_customer_url(self, customer_uuid: str) -> str:
        """Get the API URL for a customer on Waldur B."""
        return f"{self.base_url}/api/customers/{self._normalize_uuid(customer_uuid)}/"

    def get_project_url(self, project_uuid: str) -> str:
        """Get the API URL for a project on Waldur B."""
        return f"{self.base_url}/api/projects/{self._normalize_uuid(project_uuid)}/"

    def get_version(self) -> str:
        """Get the version of the remote Waldur B instance.

        Returns:
            Version string from Waldur B.
        """
        version_info = version_retrieve.sync(client=self._api_client)
        return version_info.version

    def ping(self) -> bool:
        """Test connectivity to Waldur B."""
        offering_uuid = UUID(self.offering_uuid)
        try:
            self.list_marketplace_resources(offering_uuid=offering_uuid, page_size=1)
            self.list_marketplace_orders(offering_uuid=offering_uuid, page_size=1)
        except Exception:
            logger.exception(
                "Waldur B API not reachable at %s (resources or orders check failed)",
                self.api_url,
            )
            return False
        return True
