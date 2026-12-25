"""Abstract offering processors for different agent operational modes.

This module provides the core abstract base classes that define the interface
and common functionality for processing Waldur offerings. The processors handle
the integration between Waldur Mastermind and backend systems through different
operational patterns:

- OfferingOrderProcessor: Handles order lifecycle (create, update, terminate)
- OfferingMembershipProcessor: Manages user membership synchronization
- OfferingReportProcessor: Reports usage data from backends to Waldur

Each processor type implements specific aspects of the Waldur-backend integration
while sharing common patterns for error handling, retry logic, and API communication.
"""

from __future__ import annotations

import abc
import datetime
import math
import time as _time
from collections.abc import Callable, Collection
from dataclasses import dataclass, field
from decimal import Decimal
from enum import Enum
from http import HTTPStatus
from time import sleep
from typing import Any, ClassVar
from uuid import UUID
from zoneinfo import ZoneInfo

import httpx
from waldur_api_client.api.backend_resource_requests import (
    backend_resource_requests_retrieve,
    backend_resource_requests_set_done,
    backend_resource_requests_set_erred,
    backend_resource_requests_start_processing,
)
from waldur_api_client.api.backend_resources import backend_resources_create, backend_resources_list
from waldur_api_client.api.component_user_usage_limits import component_user_usage_limits_list
from waldur_api_client.api.marketplace_component_usages import (
    marketplace_component_usages_list,
    marketplace_component_usages_set_usage,
    marketplace_component_usages_set_user_usages,
)
from waldur_api_client.api.marketplace_component_user_usages import (
    marketplace_component_user_usages_list,
)
from waldur_api_client.api.marketplace_offering_users import (
    marketplace_offering_users_list,
)
from waldur_api_client.api.marketplace_orders import (
    marketplace_orders_approve_by_provider,
    marketplace_orders_list,
    marketplace_orders_reject_by_provider,
    marketplace_orders_retrieve,
    marketplace_orders_set_backend_id,
    marketplace_orders_set_state_done,
    marketplace_orders_set_state_erred,
)
from waldur_api_client.api.marketplace_plans import (
    marketplace_plans_retrieve,
)
from waldur_api_client.api.marketplace_provider_offerings import (
    marketplace_provider_offerings_check_unique_backend_id,
    marketplace_provider_offerings_list_course_accounts_list,
    marketplace_provider_offerings_list_project_service_accounts_list,
    marketplace_provider_offerings_retrieve,
    marketplace_provider_offerings_user_attribute_config_retrieve,
)
from waldur_api_client.api.marketplace_provider_resources import (
    marketplace_provider_resources_list,
    marketplace_provider_resources_refresh_last_sync,
    marketplace_provider_resources_retrieve,
    marketplace_provider_resources_set_as_ok,
    marketplace_provider_resources_set_backend_id,
    marketplace_provider_resources_set_backend_metadata,
    marketplace_provider_resources_set_endpoints,
    marketplace_provider_resources_set_limits,
    marketplace_provider_resources_set_membership_sync_statuses,
    marketplace_provider_resources_team_list,
)
from waldur_api_client.api.marketplace_service_providers import (
    marketplace_service_providers_keys_list,
    marketplace_service_providers_list,
    marketplace_service_providers_projects_list,
)
from waldur_api_client.api.projects import projects_list
from waldur_api_client.errors import UnexpectedStatus
from waldur_api_client.models import (
    ComponentUsageCreateRequest,
    ComponentUsageItemRequest,
    ComponentUserUsageFieldEnum,
    CourseAccount,
    OfferingUserFieldEnum,
    OrderDetailsFieldEnum,
    OrderState,
    ProjectFieldEnum,
    ProjectServiceAccount,
    ProviderOfferingDetailsFieldEnum,
    ResourceFieldEnum,
    ResourceSetLimitsRequest,
    ResourceState,
    ServiceAccountState,
    ServiceProviderFieldEnum,
)
from waldur_api_client.models.agent_processor import AgentProcessor
from waldur_api_client.models.agent_service import AgentService
from waldur_api_client.models.backend_resource_request import BackendResourceRequest
from waldur_api_client.models.backend_resource_request_backend_metadata import (
    BackendResourceRequestBackendMetadata,
)
from waldur_api_client.models.backend_resource_request_set_erred_request import (
    BackendResourceRequestSetErredRequest,
)
from waldur_api_client.models.billing_type_enum import BillingTypeEnum
from waldur_api_client.models.check_unique_backend_id_request import CheckUniqueBackendIDRequest
from waldur_api_client.models.component_usage import ComponentUsage
from waldur_api_client.models.component_usage_field_enum import ComponentUsageFieldEnum
from waldur_api_client.models.component_user_usage_bulk_create_request import (
    ComponentUserUsageBulkCreateRequest,
)
from waldur_api_client.models.component_user_usage_create_request import (
    ComponentUserUsageCreateRequest,
)
from waldur_api_client.models.member_sync_status_report_request import (
    MemberSyncStatusReportRequest,
)
from waldur_api_client.models.member_sync_status_report_result import (
    MemberSyncStatusReportResult,
)
from waldur_api_client.models.offering_component import OfferingComponent
from waldur_api_client.models.offering_user import OfferingUser
from waldur_api_client.models.offering_user_state import OfferingUserState
from waldur_api_client.models.order_approve_by_provider_request import (
    OrderApproveByProviderRequest,
)
from waldur_api_client.models.order_backend_id_request import OrderBackendIDRequest
from waldur_api_client.models.order_details import (
    OrderDetails,
)
from waldur_api_client.models.order_error_details_request import OrderErrorDetailsRequest
from waldur_api_client.models.order_provider_rejection_request import (
    OrderProviderRejectionRequest,
)
from waldur_api_client.models.project import Project
from waldur_api_client.models.project_user import ProjectUser
from waldur_api_client.models.provider_offering_details import ProviderOfferingDetails
from waldur_api_client.models.request_types import RequestTypes
from waldur_api_client.models.resource import Resource as WaldurResource
from waldur_api_client.models.resource_backend_id_request import ResourceBackendIDRequest
from waldur_api_client.models.resource_backend_metadata_request import (
    ResourceBackendMetadataRequest,
)
from waldur_api_client.models.resource_backend_metadata_request_backend_metadata import (
    ResourceBackendMetadataRequestBackendMetadata,
)
from waldur_api_client.models.resource_endpoint_request import ResourceEndpointRequest
from waldur_api_client.models.resource_endpoints_request import (
    ResourceEndpointsRequest,
)
from waldur_api_client.models.resource_set_limits_request_limits import (
    ResourceSetLimitsRequestLimits,
)
from waldur_api_client.models.service_provider import ServiceProvider
from waldur_api_client.models.user_me import UserMe
from waldur_api_client.models.username_generation_policy_enum import (
    UsernameGenerationPolicyEnum,
)
from waldur_api_client.types import UNSET, Unset

from waldur_site_agent.backend import BackendType, logger
from waldur_site_agent.backend import exceptions as backend_exceptions
from waldur_site_agent.backend import utils as backend_utils
from waldur_site_agent.backend.backends import (
    DEPARTED_OFFERING_USER_STATES,
    AbstractUsernameManagementBackend,
    BaseBackend,
    PendingOrderDecision,
    UnknownUsernameManagementBackend,
)
from waldur_site_agent.backend.exceptions import BackendError
from waldur_site_agent.backend.structures import BackendResourceInfo
from waldur_site_agent.common import (
    agent_identity_management,
    initial_passwords,
    resource_api_keys,
    software_catalog,
    spending_limits,
    structures,
    usage_accrual,
    usage_rounding,
    utils,
)
from waldur_site_agent.common.api_values import present
from waldur_site_agent.common.healthz import touch_heartbeat
from waldur_site_agent.common.structures import AccountType

# Module-level cache for offering user attribute configs.
# Keyed by offering UUID, stores (fields_list, exposed_names, timestamp).
# TTL of 300s avoids redundant API calls when event handlers
# create a new processor per STOMP message.
_ATTRIBUTE_CONFIG_CACHE: dict[str, tuple[list[OfferingUserFieldEnum], list[str], float]] = {}
_ATTRIBUTE_CONFIG_TTL = 300  # seconds

# Touch the liveness heartbeat after every N items in long per-offering loops.
_HEARTBEAT_BATCH_SIZE = 10


def _is_transient_waldur_api_error(e: Exception) -> bool:
    """Whether the exception is a transient Waldur API failure worth retrying.

    Covers server-side errors (HTTP 5xx), rate limiting (429) and network-level
    failures. Other client errors (4xx) indicate a real problem with the request
    and are not transient.
    """
    if isinstance(e, httpx.TransportError):
        return True
    return isinstance(e, UnexpectedStatus) and (
        e.status_code >= HTTPStatus.INTERNAL_SERVER_ERROR
        or e.status_code == HTTPStatus.TOO_MANY_REQUESTS
    )


#: How many failed users a user-sync failure log line names before summarising the rest.
_MAX_FAILED_USERS_IN_MESSAGE = 10


def _describe_failed_users(verb: str, failed: object) -> str:
    """One clause for the user-sync failure log line: the users, capped, and the first cause."""
    if not isinstance(failed, dict) or not failed:
        return ""
    names = sorted(failed)
    shown = ", ".join(names[:_MAX_FAILED_USERS_IN_MESSAGE])
    more = len(names) - _MAX_FAILED_USERS_IN_MESSAGE
    if more > 0:
        shown += f" and {more} more"
    first = names[0]
    return (
        f"could not {verb} {len(names)} user(s): {shown} "
        f"(first error, {first}: {failed[first]})"
    )


_TERMINAL_ORDER_STATES = frozenset(
    {OrderState.DONE, OrderState.CANCELED, OrderState.REJECTED, OrderState.ERRED}
)

# The reserved option that holds a resource's release in Waldur: in a create
# order's attributes, in a resource's options, and as the only key of a release
# change's new_options.
RELEASE_OPTION = "release_version"
# What a processor reports to Waldur when the agent carries out release changes.
RELEASE_CHANGES_CAPABILITY = "release_changes"


def _url_is_under(url: httpx.URL, base: httpx.URL) -> bool:
    """Whether url is base or below it, comparing normalised scheme, host, port and path."""
    if (url.scheme, url.host, url.port) != (base.scheme, base.host, base.port):
        return False
    base_path = base.path.rstrip("/")
    return url.path == base_path or url.path.startswith(base_path + "/")


def _serialize_attr_value(val: object) -> object:
    """Convert OfferingUser attribute values to JSON-serializable types."""
    if isinstance(val, datetime.date):
        return val.isoformat()
    if isinstance(val, Enum):
        return val.value
    return val


class UsageAnomalyError(Exception):
    """Raised when every reported component is anomalous.

    An anomalous component is one whose new usage is lower than previously
    reported usage for the same billing period. Individual anomalous
    components are omitted from ``set_usage`` and do not raise; this
    exception is only used when nothing remains to submit.
    """


class ObjectNotFoundError(Exception):
    """Raised when a required object cannot be found in Waldur or backend.

    This exception is used throughout the processors when attempting to
    retrieve resources, users, or other objects that should exist but
    cannot be located in either Waldur or the backend system.
    """


class OfferingBaseProcessor(abc.ABC):
    """Abstract base class for all offering processors.

    This class provides the common foundation for all offering processors,
    including Waldur API client setup, backend initialization, and shared
    utility methods. All concrete processor implementations inherit from
    this class to ensure consistent behavior and interface.

    The processor handles:
    - Waldur REST API client configuration and authentication
    - Backend system selection and initialization based on offering configuration
    - Username management backend setup
    - Common error handling and logging patterns

    Attributes:
        BACKEND_TYPE_KEY: Key used to identify which backend to use for this processor
        offering: The offering configuration being processed
        timezone: Timezone for billing period calculations
        waldur_rest_client: Authenticated client for Waldur API access
        resource_backend: Backend implementation for this offering
    """

    BACKEND_TYPE_KEY = "abstract"

    def __init__(
        self,
        offering: structures.Offering,
        waldur_rest_client: utils.AuthenticatedClient,
        timezone: str = "",
        resource_backend: BaseBackend | None = None,
        resource_backend_version: str | None = None,
        waldur_offering: ProviderOfferingDetails | None = None,
        service_provider: ServiceProvider | None = None,
        current_user: UserMe | None = None,
        expose_backend_error_details: bool = True,
    ) -> None:
        """Initialize the offering processor.

        Args:
            offering: The offering configuration to process
            waldur_rest_client: HTTP Client for Waldur API
            timezone: Timezone for billing period calculations (defaults to UTC)
            resource_backend: Backend instance for resource operations
                (optional, will be created if not provided)
            resource_backend_version: Version of the resource backend
                (optional, will be determined if not provided)
            waldur_offering: Provider offering details
                (optional, will be fetched if not provided)
            service_provider: Service provider of the offering
                (optional, will be fetched if not provided)
            current_user: Authenticated Waldur user of the client
                (optional, will be fetched if not provided)
            expose_backend_error_details: Whether to forward raw exception
                details to Waldur when marking objects as ERRED

        Raises:
            BackendError: If unable to create a backend for the offering
        """
        self.offering: structures.Offering = offering
        self.timezone: str = timezone
        self.waldur_rest_client = waldur_rest_client
        self.expose_backend_error_details = expose_backend_error_details
        # One offering-scoped listing covers every project under the offering,
        # so cache it per offering (keyed by offering uuid) and reuse it across
        # resources within a processing pass instead of re-fetching per resource.
        self._service_accounts_cache: dict[str, list[ProjectServiceAccount]] = {}
        self._course_accounts_cache: dict[str, list[CourseAccount]] = {}
        # Use dependency injection if backend is provided, otherwise create it
        if resource_backend is not None:
            self.resource_backend = resource_backend
            self.resource_backend_version = resource_backend_version or "unknown"
        else:
            self.resource_backend, self.resource_backend_version = utils.get_backend_for_offering(
                offering, self.BACKEND_TYPE_KEY
            )

        self.resource_backend.timezone = timezone
        self.resource_backend.waldur_rest_client = waldur_rest_client
        self._bind_backend_client()

        if self.resource_backend.backend_type == BackendType.UNKNOWN.value:
            raise backend_exceptions.BackendError(
                f"Unable to create backend for {self.offering.name}"
            )

        if current_user is None:
            current_user = utils.get_current_user_from_client(self.waldur_rest_client)
        self.current_user = current_user
        self._print_current_user()

        if waldur_offering is None:
            waldur_offering = marketplace_provider_offerings_retrieve.sync(
                client=self.waldur_rest_client,
                uuid=self.offering.api_uuid,
                field=[
                    ProviderOfferingDetailsFieldEnum.COMPONENTS,
                    ProviderOfferingDetailsFieldEnum.CUSTOMER_UUID,
                    ProviderOfferingDetailsFieldEnum.PARTITIONS,
                    ProviderOfferingDetailsFieldEnum.PLUGIN_OPTIONS,
                ],
            )
        self.waldur_offering = waldur_offering
        utils.extend_backend_components(
            self.offering, present(self.waldur_offering.components, "offering.components")
        )

        if service_provider is None:
            service_providers = marketplace_service_providers_list.sync(
                customer_uuid=present(self.waldur_offering.customer_uuid, "offering.customer_uuid"),
                client=self.waldur_rest_client,
                field=[ServiceProviderFieldEnum.UUID],
            )
            if not service_providers:
                # Typically a personal access token bound to the offering only, on
                # a Waldur older than waldur/waldur-mastermind#1276, which hides the
                # offering's service provider from it.
                raise backend_exceptions.ConfigurationError(
                    f"No service provider of offering {self.offering.name} is visible to "
                    "the configured Waldur API token. If it is a personal access token "
                    "bound to the offering, this Waldur does not let such a token see "
                    "the service provider: bind it to the service provider or leave it "
                    "unbound."
                )
            service_provider = service_providers[0]

        self.service_provider = service_provider
        self.resource_backend.service_provider_uuid = present(
            self.service_provider.uuid, "service_provider.uuid"
        ).hex
        self.resource_backend.offering_partitions = sorted(
            p.partition_name for p in (self.waldur_offering.partitions or []) if p.partition_name
        )
        # Per-offering QoS enforcement flag (plugin_options.enforce_qos). The
        # backend resolves it against any agent-level override. Only backends
        # that model QoS enforcement (SLURM) read this attribute.
        if hasattr(self.resource_backend, "offering_enforce_qos"):
            plugin_options = getattr(self.waldur_offering, "plugin_options", None)
            props = getattr(plugin_options, "additional_properties", None)
            enforce_qos = props.get("enforce_qos") if isinstance(props, dict) else None
            self.resource_backend.offering_enforce_qos = bool(enforce_qos)

        # Per-cycle cache for offering users (avoids redundant API calls)
        self._offering_users_cache: list[OfferingUser] | None = None
        # Offering users still waiting for an initial password, read once per pass
        # (see initial_passwords); None until read.
        self._initial_passwords_waiting: dict[str, str] | None = None
        # Unfiltered username set used when preserve_unmanaged_backend_users is on.
        self._known_offering_usernames_cache: set[str] | None = None
        # Set when the unfiltered fetch fails; remaining resources skip the retry.
        self._known_offering_usernames_fetch_failed: bool = False

    def _print_current_user(self) -> None:
        """Log information about the current authenticated Waldur user."""
        utils.print_current_user(self.current_user)

    # Mapping from OfferingUserAttributeConfig exposed field names to
    # OfferingUserFieldEnum values that should be requested from the API.
    _ATTRIBUTE_TO_FIELDS: ClassVar[dict[str, list[OfferingUserFieldEnum]]] = {
        "username": [OfferingUserFieldEnum.USER_USERNAME],
        "full_name": [
            OfferingUserFieldEnum.USER_FULL_NAME,
            OfferingUserFieldEnum.USER_FIRST_NAME,
            OfferingUserFieldEnum.USER_LAST_NAME,
        ],
        "email": [OfferingUserFieldEnum.USER_EMAIL],
        "phone_number": [OfferingUserFieldEnum.USER_PHONE_NUMBER],
        "organization": [OfferingUserFieldEnum.USER_ORGANIZATION],
        "job_title": [OfferingUserFieldEnum.USER_JOB_TITLE],
        "affiliations": [OfferingUserFieldEnum.USER_AFFILIATIONS],
        "gender": [OfferingUserFieldEnum.USER_GENDER],
        "personal_title": [OfferingUserFieldEnum.USER_PERSONAL_TITLE],
        "place_of_birth": [OfferingUserFieldEnum.USER_PLACE_OF_BIRTH],
        "country_of_residence": [OfferingUserFieldEnum.USER_COUNTRY_OF_RESIDENCE],
        "nationality": [OfferingUserFieldEnum.USER_NATIONALITY],
        "nationalities": [OfferingUserFieldEnum.USER_NATIONALITIES],
        "organization_country": [OfferingUserFieldEnum.USER_ORGANIZATION_COUNTRY],
        "organization_type": [OfferingUserFieldEnum.USER_ORGANIZATION_TYPE],
        "organization_registry_code": [OfferingUserFieldEnum.USER_ORGANIZATION_REGISTRY_CODE],
        "eduperson_assurance": [OfferingUserFieldEnum.USER_EDUPERSON_ASSURANCE],
        "civil_number": [OfferingUserFieldEnum.USER_CIVIL_NUMBER],
        "birth_date": [OfferingUserFieldEnum.USER_BIRTH_DATE],
        "identity_source": [OfferingUserFieldEnum.USER_IDENTITY_SOURCE],
        "active_isds": [OfferingUserFieldEnum.USER_ACTIVE_ISDS],
    }

    # Core fields always requested regardless of attribute config
    _CORE_FIELDS: ClassVar[list[OfferingUserFieldEnum]] = [
        OfferingUserFieldEnum.USER_UUID,
        OfferingUserFieldEnum.USERNAME,
        OfferingUserFieldEnum.URL,
        OfferingUserFieldEnum.STATE,
        OfferingUserFieldEnum.UUID,
    ]

    # POSIX identity assigned by Waldur (from the offering's PosixIdPool, or from
    # the user's uid_number/primary_gid when the offering sources them externally).
    # Always requested: these are not personal data, so they are not gated by
    # OfferingUserAttributeConfig, and a username management backend for which
    # Waldur is the source of truth cannot provision an account without them.
    # Safe to request unconditionally — RestrictedSerializerMixin keeps only the
    # `field` values it recognises and silently drops the rest, so asking an older
    # Mastermind for these yields UNSET rather than an error.
    _POSIX_FIELDS: ClassVar[list[OfferingUserFieldEnum]] = [
        OfferingUserFieldEnum.UIDNUMBER,
        OfferingUserFieldEnum.PRIMARYGROUP,
        OfferingUserFieldEnum.LOGIN_SHELL,
        OfferingUserFieldEnum.HOME_DIRECTORY,
    ]

    # Default exposed fields used when the attribute config API is unavailable.
    _DEFAULT_EXPOSED_FIELDS: ClassVar[list[str]] = ["username", "full_name", "email"]

    def _build_offering_user_fields(self) -> list[OfferingUserFieldEnum]:
        """Build the field list for offering user API calls.

        Uses a module-level TTL cache so that event-mode processors
        (created per STOMP message) don't re-fetch the config every time.
        In polling mode the cache refreshes every _ATTRIBUTE_CONFIG_TTL seconds.
        """
        offering_uuid = self.offering.uuid
        now = _time.monotonic()

        cached = _ATTRIBUTE_CONFIG_CACHE.get(offering_uuid)
        if cached is not None:
            fields, _exposed, ts = cached
            if now - ts < _ATTRIBUTE_CONFIG_TTL:
                return fields

        fields = list(self._CORE_FIELDS) + list(self._POSIX_FIELDS)
        exposed_names: list[str] = []

        try:
            attr_config = marketplace_provider_offerings_user_attribute_config_retrieve.sync(
                uuid=self.offering.api_uuid,
                client=self.waldur_rest_client,
            )
            exposed_names = attr_config.exposed_fields
            logger.info(
                "Offering %s exposes user attributes: %s",
                self.offering.name,
                exposed_names,
            )

            for attr_name in exposed_names:
                api_fields = self._ATTRIBUTE_TO_FIELDS.get(attr_name)
                if api_fields:
                    fields.extend(api_fields)

        except Exception:
            logger.warning(
                "Could not fetch user attribute config for offering %s, requesting default fields",
                self.offering.name,
            )
            exposed_names = list(self._DEFAULT_EXPOSED_FIELDS)
            for attr_name in exposed_names:
                api_fields = self._ATTRIBUTE_TO_FIELDS.get(attr_name)
                if api_fields:
                    fields.extend(api_fields)

        _ATTRIBUTE_CONFIG_CACHE[offering_uuid] = (fields, exposed_names, now)
        return fields

    def _get_exposed_fields(self) -> list[str]:
        """Return the list of exposed field names from the attribute config.

        Must be called after _build_offering_user_fields (or _get_cached_offering_users)
        so that the cache is populated.
        """
        offering_uuid = self.offering.uuid
        cached = _ATTRIBUTE_CONFIG_CACHE.get(offering_uuid)
        if cached is not None:
            return cached[1]
        # Fallback: trigger a cache build and return exposed fields
        self._build_offering_user_fields()
        cached = _ATTRIBUTE_CONFIG_CACHE.get(offering_uuid)
        return cached[1] if cached else list(self._DEFAULT_EXPOSED_FIELDS)

    def _build_user_attributes_mapping(self, offering_users: list[OfferingUser]) -> dict[str, dict]:
        """Build a mapping of offering_username -> exposed user profile attributes.

        Driven by the offering's OfferingUserAttributeConfig: only fields
        the operator has chosen to expose are included. Backends with
        identity-bridge resolution use these to enrich user-creation calls
        so newly-resolved users have proper first_name / last_name / email
        instead of being created as bare username-only records.
        """
        offering_user_by_username = {ou.username: ou for ou in offering_users if ou.username}
        exposed_fields = self._get_exposed_fields()
        user_attributes: dict[str, dict] = {}
        for ou_username, ou in offering_user_by_username.items():
            attrs: dict = {}
            for field_name in exposed_fields:
                if field_name == "username":
                    continue  # handled separately via user_cuids
                # "full_name" exposes first_name and last_name as well
                if field_name == "full_name":
                    ou_attr_names = ["full_name", "first_name", "last_name"]
                else:
                    ou_attr_names = [field_name]
                for attr_name in ou_attr_names:
                    val = getattr(ou, f"user_{attr_name}", None)
                    if val is not None and not isinstance(val, type(UNSET)):
                        attrs[attr_name] = _serialize_attr_value(val)
            if attrs:
                user_attributes[ou_username] = attrs
        return user_attributes

    def _get_cached_offering_users(self) -> list[OfferingUser]:
        """Return cached offering users, fetching from API on first call.

        Uses a per-cycle cache to avoid redundant API calls when multiple
        methods need the full offering users list. The field list is built
        dynamically from the offering's OfferingUserAttributeConfig (with
        a module-level TTL cache to avoid per-event API calls).
        """
        if self._offering_users_cache is None:
            self._offering_users_cache = marketplace_offering_users_list.sync_all(
                client=self.waldur_rest_client,
                offering_uuid=[self.offering.api_uuid],
                is_restricted=False,
                field=self._build_offering_user_fields(),
            )
        return self._offering_users_cache

    def _invalidate_offering_users_cache(self) -> None:
        """Invalidate the offering users cache.

        Call this after modifying offering users (e.g., creating new ones)
        to ensure fresh data on the next access.
        """
        self._offering_users_cache = None
        self._known_offering_usernames_cache = None
        self._known_offering_usernames_fetch_failed = False

    def _bind_backend_client(self) -> None:
        """Hand the backend this processor's Waldur client, if it asks for one."""
        utils.bind_waldur_client(self.resource_backend, self.waldur_rest_client)

    def _backend_id_uniqueness_enabled(self) -> bool:
        """Whether new backend ids are checked against Waldur's history.

        On when the offering sets ``check_backend_id_uniqueness``, or when the backend
        declares it needs it (``requires_unique_backend_id``).
        """
        if self.offering.backend_settings.get("check_backend_id_uniqueness", False):
            return True
        return getattr(self.resource_backend, "requires_unique_backend_id", False) is True

    def _check_backend_id_uniqueness(self, backend_id: str) -> bool:
        """Check if backend_id is unique across offering history.

        Uses backend_settings to configure the uniqueness check:
        - check_backend_id_uniqueness: Enable/disable the check (default: False)
        - check_all_offerings: Check across all customer offerings vs. single offering
          (default: False)

        Args:
            backend_id: The backend ID to check

        Returns:
            True if the backend_id is unique, False if already used
        """
        if not self._backend_id_uniqueness_enabled():
            return True  # Skip check if not enabled

        try:
            check_all_offerings = self.offering.backend_settings.get("check_all_offerings", False)
            logger.info(
                "Checking backend_id uniqueness for: %s (check_all_offerings: %s)",
                backend_id,
                check_all_offerings,
            )
            request = CheckUniqueBackendIDRequest(
                backend_id=backend_id, check_all_offerings=check_all_offerings
            )
            response = marketplace_provider_offerings_check_unique_backend_id.sync(
                uuid=self.offering.api_uuid,
                client=self.waldur_rest_client,
                body=request,
            )

            is_unique = response.is_unique
            if not is_unique:
                logger.warning("Backend ID %s is not unique in offering history", backend_id)
            return is_unique

        except Exception as e:
            logger.warning("Failed to check backend_id uniqueness: %s", e)
            return True  # Continue with creation if check fails

    def _create_resource_with_uniqueness_check(
        self,
        waldur_resource: WaldurResource,
        user_context: dict,
    ) -> BackendResourceInfo:
        """Create resource with uniqueness checking and retry logic.

        This method implements the retry logic with backend_id uniqueness checking
        that was previously embedded in the BaseBackend.create_resource method.

        Args:
            waldur_resource: Waldur resource information
            user_context: User context containing team and offering user data

        Returns:
            Created backend resource information

        Raises:
            BackendError: If resource creation fails after all retries
        """
        # Determine resource name generation strategy
        use_project_slug = (
            present(
                waldur_resource.offering_plugin_options, "resource.offering_plugin_options"
            ).additional_properties.get("account_name_generation_policy")
            == "project_slug"
        )

        # Without the slug the backend account would be named after a placeholder.
        resource_base_id = (
            present(waldur_resource.project_slug, "resource.project_slug")
            if use_project_slug
            else present(waldur_resource.slug, "resource.slug")
        )

        # Use configurable retries if uniqueness checking is enabled or project_slug naming is used
        uniqueness_check_enabled = self._backend_id_uniqueness_enabled()
        configured_retries = self.offering.backend_settings.get("backend_id_max_retries", 50)
        max_retries = configured_retries if (use_project_slug or uniqueness_check_enabled) else 1

        # Try creating resource with generated IDs
        for retry in range(max_retries):
            logger.info("Attempt %d/%d to create a resource", retry + 1, max_retries)

            resource_backend_id = self.resource_backend._get_resource_backend_id(resource_base_id)

            # Check backend_id uniqueness if enabled
            if not self._check_backend_id_uniqueness(resource_backend_id):
                if not use_project_slug and resource_base_id == waldur_resource.slug:
                    # The next attempt would derive the same id from the same slug.
                    raise backend_exceptions.BackendError(
                        f"Unable to create resource: its name gives backend id "
                        f"{resource_backend_id}, which a resource of this offering "
                        "already used. Order it under another name"
                    )
                logger.info(
                    "Backend ID %s is not unique, trying next iteration", resource_backend_id
                )
                if use_project_slug:
                    resource_base_id = f"{waldur_resource.project_slug}-{retry}"
                continue

            # Try to create the resource in backend with this ID
            try:
                return self.resource_backend.create_resource_with_id(
                    waldur_resource, resource_backend_id, user_context
                )
            except backend_exceptions.DuplicateResourceError:
                # Resource already exists, try next iteration
                logger.info(
                    "Resource %s already exists, trying next iteration", resource_backend_id
                )
                resource_base_id = f"{waldur_resource.project_slug}-{retry}"
                continue

        # If we get here, all retries failed
        raise backend_exceptions.BackendError(
            f"Unable to create resource: after {max_retries} attempts, "
            "all generated names already exist or uniqueness check failed"
        )

    @abc.abstractmethod
    def process_offering(self) -> None:
        """Process the offering according to the specific processor type.

        This method must be implemented by concrete processor classes to handle
        their specific responsibilities (order processing, membership sync, or reporting).
        """

    def _update_offering_users(self, offering_users: list[OfferingUser]) -> bool:
        """Generate usernames for offering users and update their state accordingly.

        Args:
            offering_users: List of offering users to process
        """
        result = utils.update_offering_users(self.offering, self.waldur_rest_client, offering_users)
        if result:
            # Usernames were modified, invalidate the cache
            self._invalidate_offering_users_cache()
        return result

    def register(self, service: AgentService | None) -> AgentProcessor | None:
        """Register this processor in Waldur.

        Registration is telemetry only, so a Waldur that has no service to
        attach the processor to, or that refuses it, must not stop the
        offering from being processed.
        """
        processor_name = self.__class__.__name__
        if service is None:
            logger.info(
                "Skipping registration of the processor %s for the offering %s: "
                "the agent has no registered service.",
                processor_name,
                self.offering.name,
            )
            return None

        agent_identity_manager = agent_identity_management.AgentIdentityManager(
            self.offering, self.waldur_rest_client
        )
        backend_type = (
            self.resource_backend.__class__.__module__
            + "."
            + self.resource_backend.__class__.__name__
        )
        try:
            return agent_identity_manager.register_processor(
                service,
                processor_name,
                backend_type,
                self.resource_backend_version,
                capabilities=self.capabilities(),
            )
        except Exception as e:
            logger.warning(
                "Unable to register the processor %s for the offering %s: %s. "
                "Continuing without agent telemetry.",
                processor_name,
                self.offering.name,
                e,
            )
            return None

    def capabilities(self) -> list[str]:
        """What this processor reports it can carry out for the offering.

        Waldur lets customers change releases only while every processor
        registered under the agent's order or event service reports
        release_changes, and an event service registers the membership
        processors too. So every processor reports what the agent does with
        the offering's orders, not what its own backend does.
        """
        if self.carries_out_release_changes():
            return [RELEASE_CHANGES_CAPABILITY]
        return []

    def carries_out_release_changes(self) -> bool:
        """Whether the agent carries out the offering's releases.

        That is, creates a resource on the release its order names and moves a
        resource to another release. It does when the offering enables release
        changes and its order-processing backend supports them.
        """
        return self.offering.release_changes_enabled and self.backend_supports_releases()

    def backend_supports_releases(self) -> bool:
        """Whether the offering's order-processing backend supports releases.

        It may while release_changes_enabled is off.
        """
        if self.BACKEND_TYPE_KEY == "order_processing_backend":
            backend_class: type[BaseBackend] | None = type(self.resource_backend)
        else:
            backend_class = utils.get_backend_class_for_offering(self.offering)
        return bool(backend_class and backend_class.supports_release_changes)

    def _offering_project_service_accounts(self) -> list[ProjectServiceAccount]:
        """Every project's service accounts under the offering, cached per offering.

        Uses the offering-scoped listing (readable by an offering-scoped agent
        identity, unlike the service-provider-scoped endpoint). One fetch covers
        all projects, so it is cached and reused across resources.
        """
        if self.offering.uuid not in self._service_accounts_cache:
            self._service_accounts_cache[self.offering.uuid] = (
                marketplace_provider_offerings_list_project_service_accounts_list.sync_all(
                    self.offering.api_uuid,
                    client=self.waldur_rest_client,
                )
            )
        return self._service_accounts_cache[self.offering.uuid]

    def _offering_course_accounts(self) -> list[CourseAccount]:
        """Every project's course accounts under the offering, cached per offering."""
        if self.offering.uuid not in self._course_accounts_cache:
            self._course_accounts_cache[self.offering.uuid] = (
                marketplace_provider_offerings_list_course_accounts_list.sync_all(
                    self.offering.api_uuid,
                    client=self.waldur_rest_client,
                )
            )
        return self._course_accounts_cache[self.offering.uuid]

    def _resource_account_usernames(self, waldur_resource: WaldurResource) -> set[str]:
        """Usernames of the resource project's service and course accounts that aren't CLOSED.

        These accounts are owned by _sync_resource_service_accounts /
        _sync_resource_course_accounts, which add OK accounts and remove CLOSED
        ones. Accounts in any other state are left alone there, so they are
        returned here too.
        """
        if self.service_provider is None:
            return set()
        project_uuid = present(waldur_resource.project_uuid, "resource.project_uuid").hex
        accounts: list[ProjectServiceAccount | CourseAccount] = [
            *self._offering_project_service_accounts(),
            *self._offering_course_accounts(),
        ]
        return {
            account.username
            for account in accounts
            if account.username
            and account.project_uuid
            and account.project_uuid.hex == project_uuid
            and account.state != ServiceAccountState.CLOSED
        }

    def _sync_resource_service_accounts(self, waldur_resource: WaldurResource) -> None:
        """Sync project service accounts between Waldur and the backend resource.

        Best-effort: a failure (listing or backend error) is logged and never
        propagates, so a transient hiccup in this secondary enrichment step
        cannot flip an otherwise-healthy resource to ERRED.
        """
        logger.info(
            "Syncing service accounts for the resource %s (%s)",
            waldur_resource.name,
            waldur_resource.backend_id,
        )
        if self.service_provider is None:
            logger.warning("No service provider configured, skipping service accounts sync")
            return

        try:
            # Offering-scoped accounts cover every project; filter to this one.
            project_uuid = present(waldur_resource.project_uuid, "resource.project_uuid").hex
            service_accounts = [
                account
                for account in self._offering_project_service_accounts()
                if account.project_uuid and account.project_uuid.hex == project_uuid
            ]
            usernames_active = {
                account.username
                for account in service_accounts
                if account.username and account.state == ServiceAccountState.OK
            }
            self.resource_backend.add_users_to_resource(waldur_resource, usernames_active)

            usernames_closed = {
                account.username
                for account in service_accounts
                if account.username and account.state == ServiceAccountState.CLOSED
            }
            self.resource_backend.remove_users_from_resource(waldur_resource, usernames_closed)
        except Exception as exc:
            logger.warning(
                "Failed to sync service accounts for resource %s (%s): %s",
                waldur_resource.name,
                waldur_resource.backend_id,
                exc,
            )

    def _sync_resource_course_accounts(self, waldur_resource: WaldurResource) -> None:
        """Sync course accounts between Waldur and the backend resource.

        Best-effort (see _sync_resource_service_accounts): failures are logged
        and never propagate, so they cannot ERR the resource.
        """
        logger.info(
            "Syncing course accounts for the resource %s (%s)",
            waldur_resource.name,
            waldur_resource.backend_id,
        )
        if self.service_provider is None:
            logger.warning("No service provider configured, skipping course accounts sync")
            return

        try:
            # Offering-scoped accounts cover every project; filter to this one.
            project_uuid = present(waldur_resource.project_uuid, "resource.project_uuid").hex
            course_accounts = [
                account
                for account in self._offering_course_accounts()
                if account.project_uuid and account.project_uuid.hex == project_uuid
            ]
            usernames_active = {
                account.username
                for account in course_accounts
                if account.username and account.state == ServiceAccountState.OK
            }
            self.resource_backend.add_users_to_resource(waldur_resource, usernames_active)

            usernames_closed = {
                account.username
                for account in course_accounts
                if account.username and account.state == ServiceAccountState.CLOSED
            }
            self.resource_backend.remove_users_from_resource(waldur_resource, usernames_closed)
        except Exception as exc:
            logger.warning(
                "Failed to sync course accounts for resource %s (%s): %s",
                waldur_resource.name,
                waldur_resource.backend_id,
                exc,
            )


class OfferingOrderProcessor(OfferingBaseProcessor):
    """Processor for handling Waldur marketplace orders.

    This processor fetches pending and executing orders from Waldur and manages
    their lifecycle by creating, updating, or terminating backend resources.
    It handles the complete order workflow from approval through completion.

    The processor supports three types of orders:
    - CREATE: Creates new resources in the backend system
    - UPDATE: Modifies existing resource limits or configurations
    - TERMINATE: Removes resources from the backend system

    Order processing includes user context management, retry logic for failures,
    and comprehensive error handling with automatic order state updates.
    """

    BACKEND_TYPE_KEY = "order_processing_backend"

    def log_order_processing_error(self, order: OrderDetails, e: Exception) -> None:
        """Log detailed error information for order processing failures.

        Args:
            order: The order that failed to process
            e: The exception that occurred during processing
        """
        name = order.resource_name or "N/A"
        logger.exception(
            "Error while processing order %s (%s), type %s, state %s: %s",
            order.uuid,
            name,
            order.type_,
            order.state,
            e,
        )

    def _fetch_service_provider_ssh_keys(self) -> dict[str, str]:
        """Fetch all SSH keys for the service provider.

        Returns a mapping of key UUID (hex string) to public key text.
        Backends can use this to resolve SSH key UUID references from
        resource attributes without needing direct Waldur API access.
        """
        if self.service_provider is None:
            return {}
        try:
            keys = marketplace_service_providers_keys_list.sync(
                service_provider_uuid=present(self.service_provider.uuid, "service_provider.uuid"),
                client=self.waldur_rest_client,
            )
            if not keys:
                return {}
            return {
                str(getattr(key, "uuid", "")): getattr(key, "public_key", "")
                for key in keys
                if getattr(key, "uuid", None) and getattr(key, "public_key", None)
            }
        except Exception as e:
            logger.warning("Failed to fetch service provider SSH keys: %s", e)
            return {}

    def process_offering(self) -> None:
        """Process all pending and executing orders for this offering.

        Fetches orders from Waldur with PENDING_PROVIDER or EXECUTING status
        and processes each order according to its type and current state.
        Includes error handling and logging for individual order failures.
        """
        logger.info(
            "Processing offering %s (%s)",
            self.offering.name,
            self.offering.uuid,
        )
        if self.resource_backend.supports_cycle_preflight:
            try:
                self.resource_backend.run_preflight()
            except backend_exceptions.BackendNotReadyError as exc:
                logger.warning(
                    "Skipping order processing for offering %s: %s",
                    self.offering.name,
                    exc,
                )
                return

        orders = marketplace_orders_list.sync_all(
            client=self.waldur_rest_client,
            offering_uuid=self.offering.api_uuid,
            state=[
                OrderState.PENDING_PROVIDER,
                OrderState.EXECUTING,
            ],
        )

        if not orders:
            logger.info("There are no pending or executing orders")
            return
        for index, order in enumerate(orders):
            if index % _HEARTBEAT_BATCH_SIZE == 0:
                touch_heartbeat()
            try:
                self.process_order_with_retries(order)
            except Exception as e:
                self.log_order_processing_error(order, e)

    def get_order_info(self, order_uuid: str) -> OrderDetails | None:
        """Retrieve current order information from Waldur API.

        Args:
            order_uuid: UUID of the order to retrieve

        Returns:
            OrderDetails if found, None if retrieval fails
        """
        try:
            return marketplace_orders_retrieve.sync(client=self.waldur_rest_client, uuid=order_uuid)
        except UnexpectedStatus as e:
            logger.error("Failed to get order %s info: %s", order_uuid, e)
            return None

    def process_order_with_retries(
        self, order_info: OrderDetails, retry_count: int = 10, delay: int = 5
    ) -> None:
        """Process an order with automatic retry on failures.

        Args:
            order_info: The order to process (used directly on first attempt)
            retry_count: Maximum number of retry attempts (default: 10)
            delay: Delay in seconds between retry attempts (default: 5)
        """
        for attempt_number in range(retry_count):
            try:
                logger.info("Attempt %s of %s", attempt_number + 1, retry_count)
                if attempt_number == 0:
                    # Use the already-fetched order on the first attempt
                    order = order_info
                else:
                    # Re-fetch on retries for freshness
                    order_fetched: OrderDetails | None = self.get_order_info(
                        str(present(order_info.uuid, "order.uuid"))
                    )
                    if order_fetched is None:
                        logger.error("Failed to get order %s info", order_info.uuid)
                        return
                    order = order_fetched
                self.process_order(order)
                break
            except (UnexpectedStatus, httpx.TransportError) as e:
                self.log_order_processing_error(order, e)
                if attempt_number < retry_count - 1:
                    logger.info(
                        "Retrying order %s processing in %s seconds", order_info.uuid, delay
                    )
                    sleep(delay)
        else:
            logger.error(
                "Failed to process order %s after %s retries, skipping to the next one",
                order_info.uuid,
                retry_count,
            )

    def _current_order_state(self, order: OrderDetails) -> OrderState | None:
        """Waldur's current state of the order, or the local one if it cannot be read.

        The order object passed to process_order is fetched before provisioning
        and goes stale once the agent sets it done.
        """
        try:
            refreshed = marketplace_orders_retrieve.sync(
                client=self.waldur_rest_client,
                uuid=present(order.uuid, "order.uuid"),
                field=[OrderDetailsFieldEnum.UUID, OrderDetailsFieldEnum.STATE],
            )
        except Exception as e:
            logger.warning(
                "Unable to refresh order %s state, using the local one (%s): %s",
                order.uuid,
                order.state,
                e,
            )
            return order.state or None
        return (refreshed.state if refreshed is not None else order.state) or None

    def process_order(self, order: OrderDetails) -> None:
        """Process a single order through its complete lifecycle.

        Handles order approval (if needed), determines the order type,
        and delegates to the appropriate processing method. Updates
        order state to DONE on success or ERRED on failure.

        Args:
            order: The order to process
        """
        # Whether the backend provisioning calls have begun. Failures before
        # this point (evaluation, approval, rejection) keep the order pending;
        # failures after it mark the order erred.
        provisioning_started = False
        order_uuid = present(order.uuid, "order.uuid")
        try:
            logger.info(
                "Processing order %s (%s) type %s, state %s",
                order.resource_name or "N/A",
                order.uuid,
                order.type_,
                order.state,
            )

            if order.state in [OrderState.DONE, OrderState.ERRED]:
                logger.info(
                    "Order %s (%s) is in a terminal state %s, skipping processing",
                    order.resource_name or "N/A",
                    order.uuid,
                    order.state,
                )
                return

            if order.state == OrderState.EXECUTING:
                logger.info("Order is executing already, no need for approval")
            elif order.state == OrderState.PENDING_PROVIDER:
                try:
                    decision = self.resource_backend.evaluate_pending_order(
                        order, self.waldur_rest_client
                    )
                except backend_exceptions.OrderRejectedError as rejection:
                    logger.info("Rejecting the order: %s", rejection)
                    rejection_response = marketplace_orders_reject_by_provider.sync_detailed(
                        client=self.waldur_rest_client,
                        uuid=order_uuid,
                        body=OrderProviderRejectionRequest(
                            provider_rejection_comment=str(rejection)
                        ),
                    )
                    if not 200 <= int(rejection_response.status_code) < 300:  # noqa: PLR2004
                        logger.warning(
                            "Waldur did not reject order %s (%s): %s; it is evaluated "
                            "again in the next cycle",
                            order.uuid,
                            int(rejection_response.status_code),
                            rejection_response.content[:500].decode(errors="replace"),
                        )
                    return
                if decision == PendingOrderDecision.ACCEPT:
                    logger.info("Approving the order")
                    approval_response = marketplace_orders_approve_by_provider.sync_detailed(
                        client=self.waldur_rest_client,
                        uuid=order_uuid,
                        body=OrderApproveByProviderRequest(),
                    )
                    logger.info(
                        "Approval response status: %s",
                        approval_response.status_code,
                    )
                    logger.info("Refreshing the order")
                    order = marketplace_orders_retrieve.sync(
                        client=self.waldur_rest_client, uuid=order_uuid
                    )
                    logger.info(
                        "Order state after approval: %s",
                        order.state,
                    )
                elif decision == PendingOrderDecision.REJECT:
                    logger.info("Rejecting the order")
                    marketplace_orders_reject_by_provider.sync_detailed(
                        client=self.waldur_rest_client,
                        uuid=order_uuid,
                        body=OrderProviderRejectionRequest(),
                    )
                    return
                elif decision == PendingOrderDecision.PENDING:
                    logger.info(
                        "Order %s kept pending, will re-evaluate on next cycle",
                        order.uuid,
                    )
                    return
            else:
                logger.warning(
                    "The order %s %s (%s) is in unexpected state %s, skipping processing",
                    order.type_,
                    order.resource_name,
                    order.uuid,
                    order.state,
                )
                return

            provisioning_started = True
            order_is_done = False
            if order.type_ in (RequestTypes.CREATE, RequestTypes.RESTORE):
                order_is_done = self._process_create_order(order)

            if order.type_ == RequestTypes.UPDATE:
                order_is_done = self._process_update_order(order)

            if order.type_ == RequestTypes.TERMINATE:
                order_is_done = self._process_terminate_order(order)

            logger.info(
                "Order %s processing result: order_is_done=%s",
                order.uuid,
                order_is_done,
            )

            if order_is_done:
                logger.info("Marking order %s as done", order.uuid)
                waldur_order_refreshed = marketplace_orders_retrieve.sync(
                    client=self.waldur_rest_client,
                    uuid=order_uuid,
                    field=[
                        OrderDetailsFieldEnum.UUID,
                        OrderDetailsFieldEnum.STATE,
                    ],
                )
                logger.info(
                    "Order %s refreshed state: %s",
                    order.uuid,
                    waldur_order_refreshed.state,
                )
                if waldur_order_refreshed.state == OrderState.EXECUTING:
                    done_response = marketplace_orders_set_state_done.sync_detailed(
                        client=self.waldur_rest_client, uuid=order_uuid
                    )
                    logger.info(
                        "set_state_done response for order %s: %s",
                        order.uuid,
                        done_response.status_code,
                    )
                else:
                    logger.warning(
                        "Order %s is in state %s instead of EXECUTING, "
                        "skipping set_state_done operation",
                        order.uuid,
                        waldur_order_refreshed.state,
                    )

                logger.info("The order %s has been successfully processed", order.uuid)

                try:
                    self._post_process_order(order)
                except Exception as e:
                    # The backend did its part and the order is done; erring it
                    # now would misreport a working resource. Users and accounts
                    # left unsynced here are picked up by membership sync.
                    logger.exception(
                        "Post-processing of done order %s failed, leaving the order done; "
                        "membership sync will retry: %s",
                        order.uuid,
                        e,
                    )
            else:
                logger.warning(
                    "Order %s processing was not finished (order_is_done=False), "
                    "skipping to the next one",
                    order.uuid,
                )

        except backend_exceptions.BackendNotReadyError as e:
            logger.warning(
                "Order %s not ready for processing yet, will retry on next cycle: %s",
                order.uuid,
                e,
            )
        except Exception as e:
            if _is_transient_waldur_api_error(e):
                # A Waldur API hiccup (5xx / network failure) says nothing about
                # the order itself — leave its state unchanged and let
                # process_order_with_retries or the next polling cycle retry it.
                logger.warning(
                    "Transient Waldur API error while processing order %s, "
                    "keeping order state %s: %s",
                    order.uuid,
                    order.state,
                    e,
                )
                raise
            if not provisioning_started:
                # Nothing has been provisioned yet, so erring the order (which
                # would also terminate the resource) is never the right
                # outcome — keep it pending and re-evaluate on the next cycle.
                logger.exception(
                    "Evaluation of pending order %s failed, keeping it pending: %s",
                    order.uuid,
                    e,
                )
                return
            logger.exception(
                "Error while processing order %s (%s %s), current state %s: %s",
                order_uuid.hex,
                order.type_,
                order.resource_name,
                order.state,
                e,
            )
            current_state = self._current_order_state(order)
            # Re-read: the local order is stale. An order Waldur already finished
            # (done, canceled, rejected, erred) must not be overwritten with ERRED.
            if current_state not in _TERMINAL_ORDER_STATES:
                error_message, error_traceback = utils.format_waldur_error_details(
                    e, self.expose_backend_error_details
                )
                order_error_details_request = OrderErrorDetailsRequest(
                    error_message=error_message,
                    error_traceback=error_traceback,
                )
                try:
                    marketplace_orders_set_state_erred.sync_detailed(
                        client=self.waldur_rest_client,
                        uuid=order_uuid,
                        body=order_error_details_request,
                    )
                    logger.info("Order %s set to erred", order.uuid)
                except Exception as erred_exc:
                    logger.exception(
                        "Failed to set order %s to erred state: %s",
                        order.uuid,
                        erred_exc,
                    )
            else:
                logger.warning(
                    "Order %s is already in terminal state %s, not setting it to erred",
                    order.uuid,
                    current_state,
                )

    def _create_resource(
        self,
        waldur_resource: WaldurResource,
        user_context: dict,
    ) -> BackendResourceInfo | None:
        """Create a new resource in the backend system.

        Enriches user_context with pre-resolved data (plan quotas, SSH keys)
        before delegating to the backend. After creation, pushes backend_metadata
        and resource limits to Waldur.

        Args:
            waldur_resource: Waldur resource information
            user_context: User context containing team and offering user data

        Returns:
            Created backend resource or None if creation failed

        Raises:
            BackendError: If resource creation fails
        """
        logger.info("Creating resource %s", waldur_resource.name)

        resource_uuid = present(waldur_resource.uuid, "resource.uuid")

        # Enrich user_context with pre-resolved data for backends
        plan_uuid = getattr(waldur_resource, "plan_uuid", None)
        user_context["plan_quotas"] = self._resolve_plan_limits(
            plan_uuid, waldur_resource.name or ""
        )
        user_context["ssh_keys"] = self._fetch_service_provider_ssh_keys()

        # Use the provided user context for resource creation
        backend_resource_info = self._create_resource_with_uniqueness_check(
            waldur_resource, user_context
        )
        if backend_resource_info.backend_id == "":
            msg = f"Unable to create a backend resource for offering {self.offering}"
            raise backend_exceptions.BackendError(msg)

        logger.info("Updating resource metadata in Waldur")
        marketplace_provider_resources_set_backend_id.sync(
            client=self.waldur_rest_client,
            uuid=resource_uuid,
            body=ResourceBackendIDRequest(backend_id=backend_resource_info.backend_id),
        )
        logger.info("Resource backend id is set to %s", backend_resource_info.backend_id)

        if backend_resource_info.limits:
            marketplace_provider_resources_set_limits.sync(
                uuid=resource_uuid,
                body=ResourceSetLimitsRequest(
                    limits=ResourceSetLimitsRequestLimits.from_dict(backend_resource_info.limits)
                ),
                client=self.waldur_rest_client,
            )
            logger.info("Resource limits are set to %s", backend_resource_info.limits)

        # Push backend metadata if the backend provided any
        if backend_resource_info.backend_metadata:
            try:
                marketplace_provider_resources_set_backend_metadata.sync(
                    uuid=resource_uuid,
                    client=self.waldur_rest_client,
                    body=ResourceBackendMetadataRequest(
                        backend_metadata=ResourceBackendMetadataRequestBackendMetadata.from_dict(
                            backend_resource_info.backend_metadata
                        )
                    ),
                )
                logger.info("Pushed backend metadata to Waldur resource")
            except Exception as e:
                logger.warning("Failed to push backend metadata to Waldur: %s", e)

        # Push access endpoints if the backend provided any.
        if backend_resource_info.endpoints:
            try:
                marketplace_provider_resources_set_endpoints.sync(
                    uuid=resource_uuid,
                    client=self.waldur_rest_client,
                    body=ResourceEndpointsRequest(
                        endpoints=[
                            ResourceEndpointRequest(name=endpoint["name"], url=endpoint["url"])
                            for endpoint in backend_resource_info.endpoints
                        ]
                    ),
                )
                logger.info(
                    "Pushed %d access endpoint(s) to Waldur resource",
                    len(backend_resource_info.endpoints),
                )
            except Exception as e:
                logger.warning("Failed to push access endpoints to Waldur: %s", e)

        self._provision_resource_api_keys(waldur_resource, backend_resource_info)

        return backend_resource_info

    def _provision_resource_api_keys(
        self,
        waldur_resource: WaldurResource,
        backend_resource_info: BackendResourceInfo,
    ) -> None:
        """Generate the resource's API keys and report each to Waldur.

        The agent decides the count: ``api_keys_per_resource`` in the backend
        settings, or two, so one can be rotated with no downtime. Keys are reported
        as they are applied, so a failure part-way leaves the already-reported keys
        usable and the rest unminted; without per-key management there is no add
        command, so a shortfall is only recovered by a restore.
        Runs on both fresh creates and restores/re-creates — a restored resource
        has no keys (they were removed on terminate), so it must be re-provisioned
        or it would come back with no way to authenticate.

        Where the offering manages keys one by one and the backend can mint a key
        on request, none are minted: users request their own keys, and a
        replacement can be requested before the old key is deleted, so the pair is
        not what makes rotation safe there. It would only add two shared keys with
        no assignee and no limits. Stale keys are still cleared either way.
        """
        if not getattr(self.resource_backend, "supports_resource_api_keys", False):
            return
        minted_on_request = resource_api_keys.manages_api_keys(waldur_resource) and getattr(
            self.resource_backend, "supports_resource_api_key_lifecycle", False
        )
        try:
            utils.provision_resource_api_keys(
                self.waldur_rest_client,
                present(waldur_resource.uuid, "resource.uuid").hex,
                backend_resource_info.backend_id,
                self.resource_backend,
                count=0
                if minted_on_request
                else resource_api_keys.configured_key_count(self.offering.backend_settings),
            )
        except Exception as e:
            logger.warning("Failed to provision the resource API keys: %s", e)

    def _fetch_user_context_for_resource(self, resource_uuid: UUID) -> dict:
        """Fetch comprehensive user context for resource operations.

        Retrieves project team members and offering users, creating mappings
        for efficient user lookup during resource creation and management.

        Args:
            resource_uuid: UUID of the resource to fetch context for

        Returns:
            Dictionary containing:
            - team: List of project team members
            - offering_users: List of offering users with usernames
            - user_mappings: Mapping of user UUIDs to ProjectUser objects
            - offering_user_mappings: Mapping of user UUIDs to OfferingUser objects

        Raises:
            ObjectNotFoundError: If no team members found for the resource
        """
        try:
            logger.info("Fetching user context for resource %s", resource_uuid)
            # Get project team members.  The retry only fires when the list is
            # completely empty, covering the race where a STOMP create-order event
            # arrives before Waldur has committed the initial team membership row.
            # It does NOT help when the team is non-empty but stale (new member
            # missing) — that case breaks on attempt 1.
            max_attempts = self.resource_backend.team_fetch_attempts
            retry_delay = self.resource_backend.team_fetch_delay
            team = None
            for attempt in range(max_attempts):
                team = marketplace_provider_resources_team_list.sync(
                    client=self.waldur_rest_client, uuid=resource_uuid
                )
                if team:
                    break
                if attempt < max_attempts - 1:
                    logger.info(
                        "No team members yet for resource %s, retrying in %.0fs (attempt %d/%d)",
                        resource_uuid,
                        retry_delay,
                        attempt + 1,
                        max_attempts,
                    )
                    sleep(retry_delay)

            if not team:
                raise ObjectNotFoundError(f"No team members found for resource {resource_uuid}")  # noqa: TRY301

            user_uuids = {user.uuid for user in team}

            # Get offering users
            offering_users_all = self._get_cached_offering_users()

            if not offering_users_all:
                logger.warning("No offering users found for offering %s", self.offering.uuid)
                offering_users = []
            else:
                # Filter offering users to only those in the project team
                offering_users = [
                    offering_user
                    for offering_user in offering_users_all
                    if offering_user.user_uuid in user_uuids
                ]

            # Create user mappings for easy lookup
            user_mappings = {user.uuid: user for user in team}
            offering_user_mappings = {
                offering_user.user_uuid: offering_user for offering_user in offering_users
            }
        except Exception as e:
            logger.warning("Failed to fetch user context for resource %s: %s", resource_uuid, e)
            return {
                "team": [],
                "offering_users": [],
                "user_mappings": {},
                "offering_user_mappings": {},
            }
        else:
            return {
                "team": team,
                "offering_users": offering_users,
                "user_mappings": user_mappings,
                "offering_user_mappings": offering_user_mappings,
            }

    def _add_users_to_resource(
        self,
        waldur_resource: WaldurResource,
        user_context: dict,
    ) -> None:
        """Add offering users to the backend resource.

        Updates offering user usernames if needed and adds all users
        with valid usernames to the backend resource.

        Builds the same ``user_cuids`` / ``user_roles`` / ``user_attributes``
        mappings that ``OfferingMembershipProcessor._sync_resource_users``
        threads through, so backends with identity-bridge resolution
        (e.g. Waldur federation) can resolve users by their real CUID and
        apply their actual project role. Without these mappings the Waldur
        backend would fall back to using the offering username as the
        identity-bridge username (creating phantom users on the target
        instance) and to ``DEFAULT_PROJECT_ROLE_NAME = PROJECT.ADMIN`` for
        every added user.

        Args:
            waldur_resource: The Waldur resource to add users to
            user_context: User context containing offering users and mappings
        """
        logger.info("Adding users to resource")
        offering_users = user_context["offering_users"]

        # Update offering user usernames (only for users with blank usernames)
        if self._update_offering_users(offering_users):
            # Refresh local user_context cache
            user_context_new = self._fetch_user_context_for_resource(
                present(waldur_resource.uuid, "resource.uuid")
            )
            user_context.update(user_context_new)

        offering_users = user_context["offering_users"]
        team = user_context.get("team", [])

        logger.info(
            "Using %s (%s) offering users, user count: %s",
            self.offering.name,
            self.offering.uuid,
            len(offering_users),
        )

        # Filter only team members with usernames set and in OK state
        offering_usernames = {
            offering_user.username
            for offering_user in offering_users
            if offering_user.state == OfferingUserState.OK
        }

        if not offering_usernames:
            logger.info("No users to add to resource")
            return

        user_cuids = {
            ou.username: ou.user_username
            for ou in offering_users
            if ou.username and ou.user_username and not isinstance(ou.user_username, type(UNSET))
        }

        user_roles = {
            member.offering_user_username: member.role
            for member in team
            if member.offering_user_username and member.role
        }

        user_attributes = self._build_user_attributes_mapping(offering_users)

        self.resource_backend.add_users_to_resource(
            waldur_resource,
            offering_usernames,
            homedir_umask=self.offering.backend_settings.get("default_homedir_umask", "0077"),
            user_cuids=user_cuids,
            user_roles=user_roles,
            user_attributes=user_attributes,
        )

    def _get_order_backend_id(self, order: OrderDetails) -> str:
        return order.backend_id or ""

    def _poll_async_target_order(self, order: OrderDetails) -> bool | None:
        """Poll target order on an async backend when order.backend_id is set.

        Returns:
            True when the target order completed successfully.
            False when the target order is still in progress.
            None when this order is not in async polling mode.
        """
        if not self.resource_backend.supports_async_orders:
            return None

        order_backend_id = self._get_order_backend_id(order)
        if not order_backend_id:
            return None

        failed_prefix = self.resource_backend.failed_pending_order_prefix
        if failed_prefix and order_backend_id.startswith(failed_prefix):
            # The tracked operation failed and Waldur retried the order: run it again.
            # Also reached when the prefix was written but erring the order then
            # failed (the API was down): the order is still executing, and the
            # operation reruns without a Retry. Backends that set the prefix must
            # therefore tolerate a rerun, as they must for a Retry.
            logger.info("Order %s was retried after %s failed", order.uuid, order_backend_id)
            return None

        try:
            done = self.resource_backend.check_pending_order(order_backend_id)
        except backend_exceptions.BackendError:
            if failed_prefix:
                self._mark_async_target_order_failed(order, failed_prefix + order_backend_id)
            raise
        if done:
            logger.info("Target order %s completed successfully", order_backend_id)
            return True

        logger.info("Target order %s still pending", order_backend_id)
        return False

    def _mark_async_target_order_failed(self, order: OrderDetails, failed_id: str) -> None:
        """Record on the order that its tracked operation failed, so a retry reruns it."""
        try:
            marketplace_orders_set_backend_id.sync(
                client=self.waldur_rest_client,
                uuid=present(order.uuid, "order.uuid"),
                body=OrderBackendIDRequest(backend_id=failed_id),
            )
        except Exception:
            logger.exception("Unable to mark order %s as failed (%s)", order.uuid, failed_id)

    def _submit_async_target_order(self, order: OrderDetails, pending_order_id: str) -> bool:
        """Record target order UUID on the source order and keep it EXECUTING."""
        logger.info(
            "Async order created: setting order %s backend_id to %s",
            order.uuid,
            pending_order_id,
        )
        marketplace_orders_set_backend_id.sync(
            client=self.waldur_rest_client,
            uuid=present(order.uuid, "order.uuid"),
            body=OrderBackendIDRequest(backend_id=pending_order_id),
        )
        return False

    def _process_create_order(self, order: OrderDetails | None) -> bool:
        """Process a CREATE order to establish a new resource.

        Supports both synchronous and asynchronous resource creation.
        When a backend returns a pending_order_id, the source order stays
        EXECUTING until the target order completes (checked on subsequent cycles).

        Args:
            order: The CREATE order to process

        Returns:
            True if processing completed successfully, False otherwise
        """
        if not order:
            logger.error("Error during order processing: Order is None")
            return False

        resource_uuid = present(order.marketplace_resource_uuid, "order.marketplace_resource_uuid")

        # Check for pending async order (order.backend_id = target order UUID).
        # Only used by backends that opt in via supports_async_orders flag
        # (e.g., Waldur-to-Waldur federation). External systems may also set
        # order.backend_id for their own purposes, so this check must be skipped
        # for backends that don't use async order tracking.
        async_status = self._poll_async_target_order(order)
        if async_status is not None:
            if async_status:
                waldur_resource = marketplace_provider_resources_retrieve.sync(
                    uuid=resource_uuid,
                    client=self.waldur_rest_client,
                )
                self.resource_backend.sync_resource_effective_id(
                    waldur_resource, self.waldur_rest_client
                )
                self.resource_backend.on_async_order_done(
                    order, waldur_resource, self.waldur_rest_client
                )
            return async_status

        waldur_resource = marketplace_provider_resources_retrieve.sync(
            uuid=resource_uuid, client=self.waldur_rest_client
        )

        # The resource's options hold its release: the ordered one from the
        # moment the order is placed, and the target of every release change done
        # since. A RESTORE order's attributes are the ones the resource was created
        # with, so they may name a release it has since left.
        release = _resource_release(waldur_resource)
        release_left_to_provider = bool(release) and not self.carries_out_release_changes()
        if release_left_to_provider and self.backend_supports_releases():
            # The backend could install the release, so leaving it to the
            # provider would only hide the missing setting.
            msg = (
                f"The site agent does not carry out releases for the offering "
                f"{self.offering.name}: release_changes_enabled is off, so it "
                f"cannot create the resource on release {release}."
            )
            raise BackendError(msg)

        create_resource = True
        reuse_backend_id = False
        if isinstance(waldur_resource.backend_id, str) and waldur_resource.backend_id != "":
            logger.info(
                "Waldur resource backend id is not empty %s, checking backend resource data",
                waldur_resource.backend_id,
            )
            backend_resource_info = self.resource_backend.pull_resource(waldur_resource)
            if backend_resource_info is not None:
                logger.info(
                    "Resource %s (%s) is already created, skipping creation",
                    waldur_resource.name,
                    waldur_resource.backend_id,
                )
                create_resource = False
            else:
                logger.warning(
                    "Resource %s has backend_id %s but pull_resource returned None, "
                    "will re-create with the same backend_id",
                    waldur_resource.name,
                    waldur_resource.backend_id,
                )
                reuse_backend_id = True

        if not create_resource:
            # Resource already exists on backend — complete the order.
            # post_create_resource is NOT called here because the resource
            # was fully set up during its original creation. Calling it again
            # would be redundant for idempotent plugins (SLURM home dirs) and
            # dangerous for non-idempotent ones (MUP allocations, OpenNebula
            # users). Membership sync will handle any user association gaps.
            return True

        if release_left_to_provider:
            # Waldur warns the provider that the agent does not install releases
            # for this offering, and leaves installing them to the provider.
            logger.warning(
                "The order-processing backend of the offering %s does not report "
                "support for releases. The provider has to make sure that the new "
                "resource %s runs release %s.",
                self.offering.name,
                waldur_resource.name,
                release,
            )

        # Fetch user context for resource creation
        user_context = self._fetch_user_context_for_resource(resource_uuid)

        if reuse_backend_id:
            # Re-create the resource with the original backend_id (e.g., after
            # a terminated resource is being restored). This preserves the
            # original SLURM account name instead of generating a new one.
            logger.info(
                "Re-creating resource %s with original backend_id %s",
                waldur_resource.name,
                waldur_resource.backend_id,
            )
            backend_resource_info = self.resource_backend.create_resource_with_id(
                waldur_resource,
                present(waldur_resource.backend_id, "resource.backend_id"),
                user_context,
            )
            # create_resource_with_id only registers the resource; unlike
            # _create_resource it does not provision keys. A restored resource has
            # none (removed on terminate), so provision them here too (F12).
            if backend_resource_info is not None:
                self._provision_resource_api_keys(waldur_resource, backend_resource_info)
        else:
            backend_resource_info = self._create_resource(waldur_resource, user_context)
        if backend_resource_info is None:
            msg = f"Unable to create the resource {waldur_resource.name}"
            raise backend_exceptions.BackendError(msg)

        # Handle async creation: set order backend_id and stay EXECUTING.
        # Only used by backends with supports_async_orders enabled.
        if backend_resource_info.pending_order_id and self.resource_backend.supports_async_orders:
            return self._submit_async_target_order(order, backend_resource_info.pending_order_id)

        waldur_resource.backend_id = backend_resource_info.backend_id

        return True

    def _process_update_order(self, order: OrderDetails) -> bool:
        """Process an UPDATE order to modify resource limits, plan or options.

        A release change (``new_options`` holding ``release_version``) is carried
        out only when the agent supports release changes for the offering, and
        fails otherwise instead of completing without moving the resource.

        Args:
            order: The UPDATE order containing new limit specifications

        Returns:
            True if update completed successfully, False otherwise

        Raises:
            ObjectNotFoundError: If the target resource is not found
        """
        resource_uuid = present(order.marketplace_resource_uuid, "order.marketplace_resource_uuid")
        async_status = self._poll_async_target_order(order)
        if async_status is not None:
            if async_status:
                waldur_resource = marketplace_provider_resources_retrieve.sync(
                    uuid=resource_uuid, client=self.waldur_rest_client
                )
                self.resource_backend.on_async_order_done(
                    order, waldur_resource, self.waldur_rest_client
                )
            return async_status

        new_options = _order_new_options(order)
        release_change = RELEASE_OPTION in new_options
        if release_change and not self.carries_out_release_changes():
            # Completing it would let Waldur record a release the resource does
            # not run. Waldur refuses new release changes once the agent stops
            # reporting the capability, but one placed before that still arrives.
            msg = (
                f"The site agent does not carry out release changes for the offering "
                f"{self.offering.name}: its order-processing backend does not support "
                "them or release_changes_enabled is off. The resource keeps its release."
            )
            raise BackendError(msg)

        if self.resource_backend.handles_update_orders:
            waldur_resource = marketplace_provider_resources_retrieve.sync(
                uuid=resource_uuid, client=self.waldur_rest_client
            )
            logger.info("Applying update order %s to %s", order.uuid, order.resource_name)
            pending_order_id = self.resource_backend.update_resource(waldur_resource, order)
            if pending_order_id and self.resource_backend.supports_async_orders:
                return self._submit_async_target_order(order, pending_order_id)
            return True

        logger.info("Updating limits for %s", order.resource_name)
        waldur_resource = marketplace_provider_resources_retrieve.sync(
            uuid=resource_uuid, client=self.waldur_rest_client
        )
        old_limits = waldur_resource.limits.to_dict() if waldur_resource.limits else {}

        waldur_resource_backend_id = present(waldur_resource.backend_id, "resource.backend_id")
        new_limits = order.limits.to_dict() if order.limits else {}

        if new_options:
            if self.resource_backend.update_resource_options(waldur_resource, new_options):
                logger.info(
                    "Applied options %s to resource %s", new_options, waldur_resource.name
                )
            elif release_change:
                msg = (
                    f"The backend did not move the resource {waldur_resource.name} to "
                    f"release {new_options[RELEASE_OPTION]}: it does not act on "
                    f"{RELEASE_OPTION}. The resource keeps its release."
                )
                raise BackendError(msg)
            else:
                logger.info(
                    "The backend does not act on resource options; options %s of "
                    "resource %s are recorded by Waldur only",
                    new_options,
                    waldur_resource.name,
                )
            # An options-only order carries no limits and keeps the plan, so the
            # plan-quota fallback below would only re-read unchanged limits.
            if not new_limits:
                return True

        if not new_limits:
            # For plan-based updates (FIXED components), the order carries
            # a new plan but no explicit limits.  Resolve the plan's
            # component quotas and use them as the new limits.
            # Use the order's plan (the NEW plan), not the resource's
            # current plan which hasn't been updated yet.
            order_plan_uuid = getattr(order, "plan_uuid", None)
            new_limits = self._resolve_plan_limits(order_plan_uuid, order.resource_name or "")
        if not new_limits:
            logger.warning(
                "Order %s (resource %s) with type Update does not include "
                "new limits and has no resolvable plan quotas",
                order.uuid,
                waldur_resource.name,
            )
        elif new_limits == old_limits:
            if self.resource_backend.has_prepaid_components():
                # Prepaid: duration may have changed (renewal) even if limits
                # are the same. Recalculate GrpTRESMins with current end_date.
                logger.info(
                    "Limits for %s unchanged but has prepaid components, "
                    "recalculating with current end_date",
                    waldur_resource.name,
                )
                self.resource_backend._setup_resource_limits(
                    waldur_resource_backend_id, waldur_resource
                )
            else:
                logger.info(
                    "Limits for %s are unchanged (%s), skipping backend update",
                    waldur_resource.name,
                    new_limits,
                )
        elif self.resource_backend.has_prepaid_components():
            # Prepaid limit change: must go through _setup_resource_limits
            # which applies duration multiplication (limit * months * unit_factor).
            # The regular set_resource_limits path only applies unit_factor.
            # Update waldur_resource.limits in-memory so _collect_resource_limits
            # picks up the new values (resource not yet updated in Waldur).
            logger.info(
                "Prepaid limits changed for %s from %s to %s, recalculating",
                waldur_resource.name,
                old_limits,
                new_limits,
            )
            resource_limits = present(waldur_resource.limits, "resource.limits")
            for key, value in new_limits.items():
                resource_limits.additional_properties[key] = value
            self.resource_backend._setup_resource_limits(
                waldur_resource_backend_id, waldur_resource
            )
        else:
            pending_order_id = self.resource_backend.set_resource_limits(
                waldur_resource_backend_id,
                new_limits,
                **utils.resource_uuid_kwargs(self.resource_backend, waldur_resource),
            )
            if pending_order_id and self.resource_backend.supports_async_orders:
                return self._submit_async_target_order(order, pending_order_id)

            logger.info(
                "The limits for %s were updated successfully from %s to %s",
                waldur_resource.name,
                old_limits,
                new_limits,
            )
        return True

    def _resolve_plan_limits(self, plan_uuid: object, resource_name: str = "") -> dict[str, int]:
        """Resolve resource limits from a plan's fixed-component quotas.

        When an offering uses FIXED billing components, the plan's quotas
        define the resource specification.  This method fetches those quotas
        so they can be treated as the effective limits during an update.

        Args:
            plan_uuid: UUID of the plan to fetch quotas from.
            resource_name: Resource name for log messages.

        Returns:
            Mapping of component type to quantity, or empty dict.
        """
        if not plan_uuid:
            return {}
        try:
            plan = marketplace_plans_retrieve.sync(
                uuid=str(plan_uuid), client=self.waldur_rest_client
            )
            if plan and hasattr(plan, "quotas") and plan.quotas:
                raw = plan.quotas.to_dict() if hasattr(plan.quotas, "to_dict") else plan.quotas
                quotas = {k: int(v) for k, v in raw.items() if v}
                if quotas:
                    logger.info(
                        "Resolved plan '%s' quotas as limits for %s: %s",
                        getattr(plan, "name", plan_uuid),
                        resource_name,
                        quotas,
                    )
                return quotas
        except Exception:
            logger.warning(
                "Failed to resolve plan quotas for %s (plan %s)",
                resource_name,
                plan_uuid,
                exc_info=True,
            )
        return {}

    def _process_terminate_order(self, order: OrderDetails) -> bool:
        """Process a TERMINATE order to remove a resource.

        Args:
            order: The TERMINATE order specifying the resource to remove

        Returns:
            True if termination completed successfully, False otherwise

        Raises:
            ObjectNotFoundError: If the target resource is not found
        """
        async_status = self._poll_async_target_order(order)
        if async_status is not None:
            return async_status

        logger.info("Terminating resource %s", order.resource_name)
        resource_uuid = present(order.marketplace_resource_uuid, "order.marketplace_resource_uuid")
        waldur_resource = marketplace_provider_resources_retrieve.sync(
            uuid=resource_uuid, client=self.waldur_rest_client
        )
        # Without the slug the backend only removes the resource, and leaves the
        # project's own account alone.
        project = {"project_slug": order.project_slug} if order.project_slug else {}

        pending_order_id = self.resource_backend.delete_resource(
            waldur_resource,
            **project,
        )
        if pending_order_id and self.resource_backend.supports_async_orders:
            return self._submit_async_target_order(order, pending_order_id)

        logger.info("Allocation has been terminated successfully")
        return True

    def _post_process_order(self, order: OrderDetails) -> bool:
        if order.type_ in (RequestTypes.CREATE, RequestTypes.RESTORE):
            logger.info(
                "Running post process order script for %s (%s)",
                order.resource_name or "N/A",
                order.uuid,
            )
            resource_uuid = present(
                order.marketplace_resource_uuid, "order.marketplace_resource_uuid"
            )

            # Get Waldur resource data
            waldur_resource: WaldurResource = marketplace_provider_resources_retrieve.sync(
                uuid=resource_uuid, client=self.waldur_rest_client
            )

            # Fetch fresh user context for adding users
            user_context = self._fetch_user_context_for_resource(resource_uuid)

            # Add users to the backend resource
            self._add_users_to_resource(waldur_resource, user_context)

            # Sync service and course accounts
            self._sync_resource_service_accounts(waldur_resource)
            self._sync_resource_course_accounts(waldur_resource)

        return True


def fetch_offering_resources(
    offering: structures.Offering,
    waldur_rest_client: utils.AuthenticatedClient,
    resource_backend: BaseBackend,
    project_uuid: str | None = None,
) -> list[WaldurResource]:
    """Waldur resources of the offering that have a backend id, in the backend's handled states.

    Module-level so the event handlers can list resources for a teardown without
    constructing a processor.
    """
    filters: dict[str, Any] = {
        "offering_uuid": [offering.api_uuid],
        "state": resource_backend.handled_resource_states,
        "field": [
            ResourceFieldEnum.UUID,
            ResourceFieldEnum.BACKEND_ID,
            ResourceFieldEnum.NAME,
            ResourceFieldEnum.SLUG,
            ResourceFieldEnum.STATE,
            ResourceFieldEnum.PROJECT_UUID,
            ResourceFieldEnum.PROJECT_SLUG,
            ResourceFieldEnum.CUSTOMER_SLUG,
            ResourceFieldEnum.RESTRICT_MEMBER_ACCESS,
            ResourceFieldEnum.BACKEND_METADATA,
            ResourceFieldEnum.LIMITS,
            ResourceFieldEnum.PAUSED,
            ResourceFieldEnum.DOWNSCALED,
            ResourceFieldEnum.ATTRIBUTES,
            ResourceFieldEnum.OFFERING_PLUGIN_OPTIONS,
            ResourceFieldEnum.OFFERING_BACKEND_ID,
            ResourceFieldEnum.PROJECT_NAME,
            ResourceFieldEnum.PROJECT_DESCRIPTION,
            ResourceFieldEnum.CUSTOMER_UUID,
            # customer_name is required by _pre_create_resource when the
            # forced reconciliation recreates a missing backend resource
            ResourceFieldEnum.CUSTOMER_NAME,
            ResourceFieldEnum.END_DATE,
            ResourceFieldEnum.END_DATE_UPDATED_AT,
            ResourceFieldEnum.PROJECT_END_DATE,
            # For backends that mirror per-period spending limits onto the backend.
            *spending_limits.resource_fields(),
        ],
    }

    if project_uuid is not None:
        filters["project_uuid"] = project_uuid
    waldur_resources = marketplace_provider_resources_list.sync_all(
        client=waldur_rest_client,
        **filters,
    )

    waldur_resources_filtered = [
        waldur_resource for waldur_resource in waldur_resources if waldur_resource.backend_id
    ]

    logger.info(
        "Fetched %s resources (%s with backend_id set) under %s offering",
        len(waldur_resources),
        len(waldur_resources_filtered),
        offering.name,
    )

    return waldur_resources_filtered


def teardown_offering_user(
    offering: structures.Offering,
    offering_user: OfferingUser,
    waldur_rest_client: utils.AuthenticatedClient,
    resource_backend: BaseBackend | None,
    username_backend: AbstractUsernameManagementBackend | None,
    resource_report: dict[str, tuple[WaldurResource, BackendResourceInfo]] | None,
) -> bool:
    """Carry out Waldur's deletion request for one offering user, in order.

    1. Claim: ``set_deleting`` first. Waldur refuses it for a row that was
       restored to a live state since the list was taken (a re-grant landed
       meanwhile), and that refusal is the signal to leave the account alone.
       Nothing on the provider side is touched before the claim holds.
    2. Drop the user's associations on the resources whose pulled report lists
       them (``resource_report``, from ``pull_resources(..., include_usage=False)``;
       None or empty when the offering has no membership backend).
    3. Release the account through the username backend, which decides against
       Waldur whether the person still holds it elsewhere (skipped when the
       backend does not implement the hook).
    4. Complete: ``set_deleted``, so Waldur can release the provider-wide identity.

    A failure in 2 or 3 stops before 4 and marks the offering user
    ERROR_DELETING, so the next sweep retries and nothing is ever marked
    Deleted while something on the cluster still refers to it. Returns whether
    the teardown completed.
    """
    username = offering_user.username
    if isinstance(username, Unset) or not username:
        # Never provisioned anywhere; nothing to tear down but the record.
        logger.info(
            "Offering user %s has no username; acknowledging its deletion directly",
            offering_user.uuid,
        )
        if not _claim_offering_user_deletion(offering_user, waldur_rest_client):
            return False
        return _complete_offering_user_deletion(offering_user, waldur_rest_client)
    logger.info(
        "Processing deletion of offering user %s (%s, state %s) on %s",
        username,
        offering_user.uuid,
        offering_user.state,
        offering.name,
    )
    if not _claim_offering_user_deletion(offering_user, waldur_rest_client):
        return False
    try:
        if resource_backend is not None and resource_report:
            _remove_user_from_reported_resources(
                resource_backend, offering_user, resource_report
            )
        if username_backend is not None:
            username_backend.release_users([offering_user], waldur_rest_client)
    except Exception:
        logger.exception(
            "Teardown of offering user %s (%s) failed; leaving it for the next cycle",
            username,
            offering_user.uuid,
        )
        utils.mark_offering_user_error_deleting(offering_user, waldur_rest_client)
        return False
    return _complete_offering_user_deletion(offering_user, waldur_rest_client)


def _claim_offering_user_deletion(
    offering_user: OfferingUser, waldur_rest_client: utils.AuthenticatedClient
) -> bool:
    try:
        return utils.claim_offering_user_deletion(offering_user, waldur_rest_client)
    except Exception:
        logger.exception(
            "Could not claim the deletion of offering user %s (%s); leaving it for the "
            "next cycle",
            offering_user.username,
            offering_user.uuid,
        )
        return False


def _complete_offering_user_deletion(
    offering_user: OfferingUser, waldur_rest_client: utils.AuthenticatedClient
) -> bool:
    try:
        utils.complete_offering_user_deletion(offering_user, waldur_rest_client)
    except Exception:
        logger.exception(
            "Offering user %s (%s) was torn down but could not be marked deleted in Waldur",
            offering_user.username,
            offering_user.uuid,
        )
        return False
    return True


def remove_user_from_resource(
    resource_backend: BaseBackend,
    waldur_resource: WaldurResource,
    offering_user: OfferingUser,
    role_name: str = "",
) -> bool:
    """The one way core removes a person from a resource.

    Shared by the role-revoke path and the deletion sweep so both hand the
    backend the same identity: the offering username, the CUID
    (``user_username``, needed by identity-bridge backends) and whatever role
    the caller knows -- the revoke event carries one, the sweep does not (the
    person has already left the project). Returns the backend's answer: True
    when an association was removed, False when there was nothing to remove.
    A failed removal raises.
    """
    user_cuid = offering_user.user_username
    if isinstance(user_cuid, Unset) or not user_cuid:
        user_cuid = None
    return resource_backend.remove_user(
        waldur_resource,
        str(offering_user.username),
        role_name=role_name,
        user_cuid=user_cuid,
    )


def _remove_user_from_reported_resources(
    resource_backend: BaseBackend,
    offering_user: OfferingUser,
    resource_report: dict[str, tuple[WaldurResource, BackendResourceInfo]],
) -> None:
    """Drop the user's associations where the backend still lists them.

    Raises on the first resource that could not be processed: an association
    left behind must block the acknowledgement. A backend answering False
    ("nothing to remove") is fine -- see BaseBackend.remove_user for the
    contract; failures are raised, never returned.
    """
    username = str(offering_user.username)
    for waldur_resource, info in resource_report.values():
        if username not in (info.users or []):
            continue
        try:
            remove_user_from_resource(resource_backend, waldur_resource, offering_user)
        except Exception as exc:
            msg = (
                f"Unable to remove user {username} from resource "
                f"{waldur_resource.backend_id}: {exc}"
            )
            raise BackendError(msg) from exc


class OfferingMembershipProcessor(OfferingBaseProcessor):
    """Processor for synchronizing user memberships between Waldur and backends.

    This processor handles bidirectional synchronization of user access and
    memberships between Waldur and backend systems. It processes resource
    status changes, user additions/removals, and maintains consistency
    between the systems.

    Key responsibilities:
    - Synchronize user lists between Waldur project teams and backend resources
    - Handle resource status changes (paused, downscaled, restored)
    - Manage user limits and permissions on backend resources
    - Process event-driven user role changes
    - Update resource metadata and sync timestamps in Waldur

    The processor supports both full synchronization and incremental updates
    based on specific events or scheduled operations.
    """

    BACKEND_TYPE_KEY = "membership_sync_backend"

    # The username backend that can release accounts, resolved lazily and once
    # per processor. Class-level defaults rather than __init__ assignments so a
    # processor built around __init__ (as the unit tests do) still resolves.
    _release_backend: AbstractUsernameManagementBackend | None = None
    _release_backend_resolved: bool = False

    def __init__(
        self,
        offering: structures.Offering,
        waldur_rest_client: utils.AuthenticatedClient,
        timezone: str = "",
        resource_backend: BaseBackend | None = None,
        resource_backend_version: str | None = None,
        expose_backend_error_details: bool = True,
    ) -> None:
        """Initialize the membership processor with per-cycle caches."""
        super().__init__(
            offering,
            waldur_rest_client,
            timezone,
            resource_backend=resource_backend,
            resource_backend_version=resource_backend_version,
            expose_backend_error_details=expose_backend_error_details,
        )
        # Per-cycle caches to avoid redundant API calls per project
        # (service/course account caches live on the base processor).
        self._team_cache: dict[str, list[ProjectUser]] = {}
        self._source_project_cache: dict[str, Project | None] = {}

    def _get_waldur_resources(self, project_uuid: str | None = None) -> list[WaldurResource]:
        """Fetch Waldur resources for this offering, optionally filtered by project.

        Args:
            project_uuid: If provided, only return resources from this project

        Returns:
            List of resources that have backend IDs and are in a non-terminated state
        """
        return fetch_offering_resources(
            self.offering, self.waldur_rest_client, self.resource_backend, project_uuid
        )

    def process_resource_by_uuid(self, resource_uuid: str) -> None:
        """Process a specific resource's status and membership data.

        This method processes a single resource identified by UUID,
        performing full synchronization of its status and user memberships.

        Args:
            resource_uuid: UUID of the resource to process

        Raises:
            ObjectNotFoundError: If the resource is not found in Waldur
        """
        logger.info("Processing resource state and membership data, uuid: %s", resource_uuid)
        logger.info("Fetching resource from Waldur")
        waldur_resource = marketplace_provider_resources_retrieve.sync(
            uuid=resource_uuid, client=self.waldur_rest_client
        )
        if waldur_resource.state not in self.resource_backend.handled_resource_states:
            logger.info(
                "Resource %s (%s) is in state %s, skipping processing",
                waldur_resource.name,
                waldur_resource.uuid,
                waldur_resource.state,
            )
            return

        logger.info(
            "Pulling resource %s (%s) from backend",
            waldur_resource.name,
            waldur_resource.backend_id,
        )
        resource_report = self.resource_backend.pull_resources(
            [waldur_resource], include_usage=False
        )
        if not resource_report:
            return
        self._process_resources(resource_report)

    def process_offering(self, recreate_missing_resources: bool = False) -> None:
        """Process all resources in this offering for membership synchronization.

        Fetches all resources for the offering and processes each one to
        synchronize user memberships, resource status, and metadata between
        Waldur and the backend system.

        Args:
            recreate_missing_resources: If True, backend resources that exist
                in Waldur but are missing on the backend are recreated before
                the synchronization (forced reconciliation, e.g. after the
                backend has lost state). By default missing resources are
                silently skipped by pull_resources.
        """
        logger.info(
            "Processing offering %s (%s)",
            self.offering.name,
            self.offering.uuid,
        )

        waldur_resources_info = self._get_waldur_resources()
        if recreate_missing_resources:
            # Recreation runs before pull_resources. A resource whose recreation
            # fails is marked ERRED here, but ERRED is a handled state, so the
            # pull below still queries the backend for it. If the backend returns
            # a stale or partially-created account at that ID, _process_resources
            # could overwrite the erred state with that stale view. This is an
            # accepted edge case: the next forced sync re-attempts recreation.
            self._recreate_missing_resources(waldur_resources_info)
        resource_report = self.resource_backend.pull_resources(
            waldur_resources_info, include_usage=False
        )

        self._process_resources(resource_report)
        self._reconcile_offering_in_username_backend()

    def _reconcile_offering_in_username_backend(self) -> None:
        """Run the username backend's offering-wide reconcile, once per pass.

        Separate from the profile sync, which only runs with a non-empty
        offering-user list: an offering whose last account is gone still has
        directory state to clean up.
        """
        try:
            username_management_backend, _ = utils.get_username_management_backend(self.offering)
            if (
                type(username_management_backend).reconcile_offering
                is AbstractUsernameManagementBackend.reconcile_offering
            ):
                return
            username_management_backend.reconcile_offering(self.waldur_rest_client)
        except Exception:
            logger.exception("Offering reconcile failed for %s", self.offering.name)

    def _fetch_source_project(self, waldur_resource: WaldurResource) -> Project | None:
        """Pre-fetch the source project for backends that mirror project metadata.

        Keeps Waldur communication in core: plugins receive the project as data
        instead of calling Waldur themselves. Returns None when the backend does
        not need it or the fetch fails. The result is cached per project for the
        duration of the cycle, so resources sharing a project fetch it once.

        Uses the service-provider-scoped projects endpoint for non-staff access.
        """
        if not self.resource_backend.requires_source_project:
            return None
        project_uuid = present(waldur_resource.project_uuid, "resource.project_uuid")
        cache_key = project_uuid.hex
        if cache_key in self._source_project_cache:
            logger.info("Using cached source project for project %s", cache_key)
            return self._source_project_cache[cache_key]
        try:
            projects = marketplace_service_providers_projects_list.sync(
                present(self.service_provider.uuid, "service_provider.uuid"),
                client=self.waldur_rest_client,
                query=cache_key,
                field=[
                    ProjectFieldEnum.OECD_FOS_2007_CODE,
                    ProjectFieldEnum.IS_INDUSTRY,
                    ProjectFieldEnum.SCIENCE_SUB_DOMAIN_CODE,
                    ProjectFieldEnum.END_DATE_UPDATED_AT,
                ],
            )
            if not projects:
                logger.warning("Source project %s not found", project_uuid)
                project = None
            elif len(projects) > 1:
                logger.warning(
                    "Query for source project %s matched %s projects, skipping",
                    project_uuid,
                    len(projects),
                )
                project = None
            else:
                project = projects[0]
        except UnexpectedStatus as e:
            logger.warning(
                "Could not fetch source project %s (status %s): %s",
                project_uuid,
                e.status_code,
                e,
            )
            project = None
        self._source_project_cache[cache_key] = project
        return project

    def _recreate_missing_resources(self, waldur_resources: list[WaldurResource]) -> None:
        """Recreate backend resources that exist in Waldur but are absent on the backend.

        Failures are reported per resource by marking it as erred in Waldur,
        so the service provider can see exactly which resources could not be
        restored.
        """
        for waldur_resource in waldur_resources:
            try:
                if self.resource_backend.recreate_missing_resource(waldur_resource):
                    logger.info(
                        "Recreated missing backend resource %s (%s)",
                        waldur_resource.name,
                        waldur_resource.backend_id,
                    )
            except Exception as e:
                logger.exception(
                    "Error while recreating missing backend resource %s: %s",
                    waldur_resource.backend_id,
                    e,
                )
                error_message, error_traceback = utils.format_waldur_error_details(
                    e, self.expose_backend_error_details
                )
                utils.mark_waldur_resources_as_erred(
                    self.waldur_rest_client,
                    [waldur_resource],
                    error_details={
                        "error_message": error_message,
                        "error_traceback": error_traceback,
                    },
                )

    def sync_all_resource_projects(self) -> None:
        """Check and correct the backend account hierarchy for all resources.

        Calls sync_resource_project for every active resource in the offering.
        Used as a periodic catch-up for STOMP deployments: Waldur does not emit
        a RESOURCE event when a project moves to a different customer, so the
        backend account parent can become stale until this runs.
        """
        logger.info(
            "Running project hierarchy sync for offering %s (%s)",
            self.offering.name,
            self.offering.uuid,
        )
        waldur_resources = self._get_waldur_resources()
        resource_report = self.resource_backend.pull_resources(
            waldur_resources, include_usage=False
        )
        for waldur_resource, _ in resource_report.values():
            try:
                source_project = self._fetch_source_project(waldur_resource)
                self.resource_backend.sync_resource_project(waldur_resource, source_project)
            except Exception as e:
                logger.exception(
                    "Error syncing project hierarchy for resource %s: %s",
                    waldur_resource.backend_id,
                    e,
                )

    def _get_user_offering_users(
        self, user_uuid: str, offering_uuid: str | None = None
    ) -> list[OfferingUser]:
        """Fetch offering users for a specific user UUID.

        Args:
            user_uuid: UUID of the user to look up
            offering_uuid: optional UUID of the offering

        Returns:
            List of offering users associated with the specified user and the offering if specified

        Raises:
            ObjectNotFoundError: If no offering users found for the user
        """
        filters: dict[str, Any] = {"user_uuid": user_uuid, "is_restricted": False}
        if offering_uuid is not None:
            filters["offering_uuid"] = [offering_uuid]
        return marketplace_offering_users_list.sync_all(client=self.waldur_rest_client, **filters)

    def process_user_role_changed(
        self,
        user_uuid: str,
        project_uuid: str,
        granted: bool,
        role_name: str = "",
    ) -> None:
        """Process a user role change event.

        Handles adding or removing a user from backend resources when their
        project role changes. Respects resource access restrictions.

        Args:
            user_uuid: UUID of the user whose role changed
            project_uuid: UUID of the project where the role changed
            granted: True if access was granted, False if revoked
            role_name: Name of the role granted/revoked (e.g. PROJECT.MANAGER)
        """
        offering_users: list[OfferingUser] = self._get_user_offering_users(
            user_uuid, self.offering.uuid
        )
        if len(offering_users) == 0:
            logger.info(
                "User %s is not linked to the offering %s (%s)",
                user_uuid,
                self.offering.name,
                self.offering.uuid,
            )
            return

        if self._update_offering_users(offering_users):
            # Refresh offering users after username generation
            offering_users = self._get_user_offering_users(user_uuid, self.offering.uuid)

        offering_user = offering_users[0]
        username = offering_user.username
        logger.info("Using offering user with username %s", username)
        if not username:
            logger.warning("Username is blank, skipping processing")
            return

        # Extract CUID (user_username) for identity resolution on remote backends
        user_cuid = offering_user.user_username
        if isinstance(user_cuid, type(UNSET)) or not user_cuid:
            user_cuid = None

        resources: list[WaldurResource] = self._get_waldur_resources(project_uuid=project_uuid)
        # A users-only pull: the usage report is irrelevant to a role change, and
        # a failing one must not swallow the membership change. On a revocation
        # the pull also decides absence -- a resource missing from the report
        # reads as "no association there", and the account would be released
        # while that association survives -- so there it has to fail loudly.
        pull_failed = False
        try:
            resource_report = self.resource_backend.pull_resources(
                resources, include_usage=False, strict=not granted
            )
            resources_to_process = [resource for resource, _ in resource_report.values()]
        except Exception:
            if granted:
                logger.exception(
                    "Unable to pull the resources of %s; the new role for %s waits "
                    "for the next cycle",
                    self.offering.name,
                    username,
                )
                return
            # The removals still have to run. Skipping them would leave the user
            # on every resource that did answer, keeping the access the role
            # change just took away -- and that is the worse direction to fail
            # in. Only the release is withheld, which the flag does below.
            logger.exception(
                "Could not pull every resource of %s; removing %s from the ones "
                "that answered and keeping their account",
                self.offering.name,
                username,
            )
            pull_failed = True
            # Not a second pull: only the Waldur resource is used below, never
            # the pulled report, and for a membership backend a pull is not a
            # read -- ldap-roles reconciles groups inside pull_resource -- so
            # repeating it would double those writes on the failure path.
            resources_to_process = resources

        removal_failed = pull_failed
        for waldur_resource in resources_to_process:
            try:
                if granted:
                    if waldur_resource.restrict_member_access:
                        logger.info("The resource is restricted, skipping new role.")
                        continue
                    self.resource_backend.add_user(
                        waldur_resource,
                        username,
                        role_name=role_name,
                        user_cuid=user_cuid,
                    )
                else:
                    remove_user_from_resource(
                        self.resource_backend, waldur_resource, offering_user, role_name
                    )
            except Exception as exc:
                if not granted:
                    removal_failed = True
                logger.error(
                    "Unable to %s user %s %s the resource %s, error: %s",
                    "add" if granted else "remove",
                    username,
                    "to" if granted else "from",
                    waldur_resource.backend_id,
                    exc,
                )

        if not granted:
            if removal_failed:
                # An association that is still live keeps the account: releasing
                # it here would disable or delete the directory entry while the
                # cluster still refers to it. The periodic sweep retries the
                # removal and releases the account once it succeeds.
                logger.warning(
                    "Not releasing the account of %s: at least one association on %s "
                    "could not be removed, or could not be read to begin with",
                    username,
                    self.offering.name,
                )
                return
            self._release_departed_users({username})

    def _release_capable_username_backend(self) -> AbstractUsernameManagementBackend | None:
        """Resolve the username backend once per processor, if it can release accounts."""
        if self._release_backend_resolved is False:
            self._release_backend = utils.get_release_capable_username_backend(self.offering)
            self._release_backend_resolved = True
        return self._release_backend

    def _release_departed_users(self, usernames: set[str]) -> None:
        """Tell the username backend which accounts just lost their resource access.

        Called after the resource backend has dropped the associations, so the
        backend never releases an account something on the cluster still refers
        to. Only names that belong to an offering user of this offering are passed
        on: service and course accounts, robot accounts and directory entries the
        agent never managed all fail to resolve here and are left untouched.
        Offering users in any state are resolved, restricted ones included --
        whether the account may actually go is the backend's call, made against
        Waldur's view of the person's remaining access.
        """
        if not usernames:
            return
        backend = self._release_capable_username_backend()
        if backend is None:
            return
        try:
            offering_users = marketplace_offering_users_list.sync_all(
                client=self.waldur_rest_client,
                offering_uuid=[self.offering.api_uuid],
                field=utils.RELEASE_OFFERING_USER_FIELDS,
            )
        except Exception:
            logger.exception(
                "Unable to resolve departed usernames to offering users of %s; "
                "their accounts are kept until the next cycle",
                self.offering.name,
            )
            return
        departed = [ou for ou in offering_users if ou.username and ou.username in usernames]
        unresolved = usernames - {ou.username for ou in departed}
        if unresolved:
            logger.info(
                "%d removed username(s) are not offering users of %s and keep their "
                "accounts: %s",
                len(unresolved),
                self.offering.name,
                ", ".join(sorted(unresolved)),
            )
        utils.release_offering_users(backend, self.offering, departed, self.waldur_rest_client)

    def _confirmed_removals(
        self,
        requested: set[str],
        returned: list[str] | None,
        waldur_resource: WaldurResource,
    ) -> set[str]:
        """The names the resource backend confirms are no longer associated.

        ``remove_users_from_resource`` logs a per-user failure and leaves that
        name out of what it returns, so the requested set is no evidence that
        anything was removed. Releasing on it would disable or delete the
        directory entry of someone the cluster still refers to; only the names
        handed back are released, and the rest wait for a cycle that removes
        them for real.

        A backend that returns None -- or anything else that cannot be read as a
        collection of names -- predates the return value and cannot be asked, so
        its names are released as they were before this check existed: an
        out-of-tree backend keeps working instead of silently never releasing.
        Anything iterable is taken at its word, so a backend handing back a
        frozenset or a dict's keys is held to the same rule as one returning a
        list. A bare string is not a collection of names; iterating one would
        release its individual characters.
        """
        if returned is None or isinstance(returned, (str, bytes)):
            confirmed = None
        else:
            try:
                confirmed = requested & set(returned)
            except TypeError:
                confirmed = None
        if confirmed is None:
            logger.warning(
                "%s.remove_users_from_resource returned %s rather than the names it "
                "removed; releasing the accounts of %s on trust",
                type(self.resource_backend).__name__,
                type(returned).__name__,
                waldur_resource.backend_id,
            )
            return set(requested)
        kept = requested - confirmed
        if kept:
            logger.warning(
                "Not releasing %d account(s) whose association on %s could not be "
                "removed: %s",
                len(kept),
                waldur_resource.backend_id,
                ", ".join(sorted(kept)),
            )
        return confirmed

    def _process_requested_deletions(self) -> None:
        """Tear down the accounts Waldur has flagged for deletion, every cycle.

        The association hook above fires once, at removal time, and Waldur's
        deletion request for the offering user arrives asynchronously -- often a
        moment *after* the role-change event that triggered the removal. A user
        who was never on a resource produces no removal at all. This sweep is
        what makes the teardown converge. It runs for every offering, username
        backend or not: associations and the acknowledgement need neither. It
        costs one filtered list request per cycle, plus one users-only pull of
        the offering's resources when there is anything to tear down.
        """
        try:
            departed = marketplace_offering_users_list.sync_all(
                client=self.waldur_rest_client,
                offering_uuid=[self.offering.api_uuid],
                state=list(DEPARTED_OFFERING_USER_STATES),
                field=utils.RELEASE_OFFERING_USER_FIELDS,
            )
        except Exception:
            logger.exception(
                "Unable to list offering users pending deletion for %s", self.offering.name
            )
            return
        if not departed:
            return
        try:
            # strict: a resource missing from the report would read as "the user
            # has no association there" and the teardown would acknowledge the
            # deletion, leaving the association behind with nothing to retry it.
            resource_report = self.resource_backend.pull_resources(
                self._get_waldur_resources(), include_usage=False, strict=True
            )
        except Exception:
            logger.exception(
                "Unable to pull the resources of %s; deletions wait for the next cycle",
                self.offering.name,
            )
            return
        for offering_user in departed:
            self.process_offering_user_deletion(offering_user, resource_report)

    def process_offering_user_deletion(
        self,
        offering_user: OfferingUser,
        resource_report: dict[str, tuple[WaldurResource, BackendResourceInfo]] | None = None,
    ) -> bool:
        """Carry out Waldur's deletion request for one offering user; see teardown_offering_user."""
        if resource_report is None:
            try:
                resource_report = self.resource_backend.pull_resources(
                    self._get_waldur_resources(), include_usage=False, strict=True
                )
            except Exception:
                logger.exception(
                    "Unable to pull the resources of %s; the teardown of %s waits "
                    "for the next cycle",
                    self.offering.name,
                    offering_user.username,
                )
                return False
        return teardown_offering_user(
            self.offering,
            offering_user,
            self.waldur_rest_client,
            self.resource_backend,
            self._release_capable_username_backend(),
            resource_report,
        )

    def _validate_offering_user_configuration(self) -> bool:
        """Validate that the offering can produce usernames for membership sync.

        Only the ``service_provider`` username generation policy requires the
        agent to mint OfferingUser records itself (gated by
        ``service_provider_can_create_offering_user``). Under every other policy
        (``waldur_username``, ``anonymized``, ``freeipa``, ``identity_claim``,
        ``full_name``) usernames are assigned by Waldur Mastermind, so that flag
        is irrelevant and must not block membership sync.

        Returns:
            True if membership sync can proceed, False otherwise.
        """
        offering_details = marketplace_provider_offerings_retrieve.sync(
            client=self.waldur_rest_client,
            uuid=self.offering.api_uuid,
            field=[ProviderOfferingDetailsFieldEnum.PLUGIN_OPTIONS],
        )
        plugin_options = present(offering_details.plugin_options, "offering.plugin_options")

        # Non-service-provider policies are handled by Mastermind; never block.
        if (
            plugin_options.username_generation_policy
            != UsernameGenerationPolicyEnum.SERVICE_PROVIDER
        ):
            return True

        service_provider_can_create = plugin_options.service_provider_can_create_offering_user
        if isinstance(service_provider_can_create, type(UNSET)) or not service_provider_can_create:
            logger.error(
                "Offering %s (%s) uses the 'service_provider' username generation policy but "
                "'service_provider_can_create_offering_user' is not set to True in plugin_options. "
                "The agent cannot generate usernames, so no SLURM associations will be created "
                "and membership sync is skipped. Enable the flag in the offering's plugin options.",
                self.offering.name,
                self.offering.uuid,
            )
            if (
                self.resource_backend.partition_enforcement_enabled
                and self.resource_backend.offering_partitions
            ):
                logger.warning(
                    "Offering %s (%s) has 'enforce_offering_partitions' enabled and partitions "
                    "%s configured, but partitions cannot be applied while membership sync is "
                    "blocked by the missing 'service_provider_can_create_offering_user' flag.",
                    self.offering.name,
                    self.offering.uuid,
                    self.resource_backend.offering_partitions,
                )
            return False
        return True

    def _refresh_local_offering_users(self) -> list[OfferingUser]:
        try:
            # Validate offering configuration for OfferingUser support
            if not self._validate_offering_user_configuration():
                return []

            # Fetch offering users
            offering_users: list[OfferingUser] = self._get_waldur_offering_users()

            # Update offering user usernames
            if self._update_offering_users(offering_users):
                # Refresh offering users after username generation
                return self._get_waldur_offering_users()
            return offering_users
        except Exception as exc:
            logger.error("Unable to refresh local offering users: %s", exc)
            return []

    def _sync_user_profiles_to_backend(self, offering_users: list[OfferingUser]) -> None:
        """Sync user profiles via the username management backend (if configured)."""
        username_management_backend, _ = utils.get_username_management_backend(self.offering)
        if not isinstance(username_management_backend, UnknownUsernameManagementBackend):
            username_management_backend.sync_user_profiles(offering_users)
        # The list above is filtered to live states; accounts Waldur wants gone
        # never reach sync_user_profiles and are swept separately -- with or
        # without a username backend, since associations and the acknowledgement
        # need neither.
        self._process_requested_deletions()

    def process_project_user_sync(self, project_uuid: str) -> None:
        """Perform full user synchronization for all resources in a project.

        This method synchronizes all users across all resources within
        a specific project, ensuring consistency between Waldur project
        teams and backend resource access.

        Args:
            project_uuid: UUID of the project to synchronize
        """
        logger.info("Processing sync of all users for project %s", project_uuid)
        resources = self._get_waldur_resources(project_uuid=project_uuid)
        resource_report = self.resource_backend.pull_resources(resources, include_usage=False)
        # Fetch offering users
        offering_users = self._refresh_local_offering_users()
        self._sync_user_profiles_to_backend(offering_users)

        # Pull backend-assigned usernames (e.g., from Waldur B offering users)
        if (
            self.offering.username_reconciliation_enabled
            and self.resource_backend.sync_offering_user_usernames(
                self.offering.uuid, self.waldur_rest_client
            )
        ):
            offering_users = self._get_waldur_offering_users()

        for waldur_resource, backend_resource_info in resource_report.values():
            try:
                logger.info(
                    "Syncing users for resource %s (%s)",
                    waldur_resource.name,
                    waldur_resource.backend_id,
                )
                self._sync_resource_users(waldur_resource, backend_resource_info, offering_users)
            except Exception as exc:
                logger.error(
                    "Unable to sync resource %s (%s), error: %s",
                    waldur_resource.name,
                    waldur_resource.backend_id,
                    exc,
                )

    def _get_waldur_offering_users(self) -> list[OfferingUser]:
        """Fetch all offering users for this offering.

        Uses the per-cycle cache and filters to actionable states: OK,
        REQUESTED, and all intermediate/error states that need username
        generation or retry (CREATING, ERROR_CREATING, PENDING_*).

        Returns:
            List of all non-restricted offering users for this offering
        """
        logger.info("Fetching Waldur offering users")
        all_offering_users = self._get_cached_offering_users()
        offering_users = [
            ou
            for ou in all_offering_users
            if ou.state
            in (
                OfferingUserState.OK,
                OfferingUserState.REQUESTED,
                OfferingUserState.CREATING,
                OfferingUserState.ERROR_CREATING,
                OfferingUserState.PENDING_ACCOUNT_LINKING,
                OfferingUserState.PENDING_ADDITIONAL_VALIDATION,
            )
        ]
        logger.info("Fetched %d offering users", len(offering_users))
        return offering_users

    def _get_known_offering_usernames(self) -> set[str]:
        """Usernames of every offering user of this offering, in any state.

        Deliberately unfiltered: a user who left their last project has an offering
        user in REQUESTED_DELETION/DELETING/DELETED (username kept), which must still
        count as Waldur-managed so it gets removed -- see gh-13. Restricted offering
        users are included for the same reason.

        Only called from _group_resource_usernames when preserve_unmanaged_backend_users
        is on. Raises on failure; the caller applies a confirmed-managed fallback.
        """
        if self._known_offering_usernames_cache is None:
            offering_users = marketplace_offering_users_list.sync_all(
                client=self.waldur_rest_client,
                offering_uuid=[self.offering.api_uuid],
                field=[OfferingUserFieldEnum.USERNAME],
            )
            self._known_offering_usernames_cache = {
                ou.username for ou in offering_users if ou.username
            }
        return self._known_offering_usernames_cache

    def _get_waldur_resource_team(
        self, resource: WaldurResource, has_consent: bool | Unset = UNSET
    ) -> list[ProjectUser]:
        cache_key = present(resource.project_uuid, "resource.project_uuid").hex
        if cache_key in self._team_cache:
            logger.info("Using cached team for project %s", cache_key)
            return self._team_cache[cache_key]
        logger.info("Fetching Waldur resource team")
        if has_consent is True and self.resource_backend.shared_project_membership:
            # Backends where many resources collapse onto one shared backend project
            # (Waldur-to-Waldur federation) must keep a user as long as they consented
            # to ANY offering with a resource in the project. Reconciling against a
            # single resource's consented team would revoke a user who consented to a
            # sibling offering but not to this one.
            team = self._get_project_wide_consented_team(resource)
        else:
            team = marketplace_provider_resources_team_list.sync(
                client=self.waldur_rest_client,
                uuid=present(resource.uuid, "resource.uuid"),
                has_consent=has_consent,
            )
        self._team_cache[cache_key] = team
        return team

    def _fetch_consented_team(self, resource_uuid: UUID) -> list[ProjectUser]:
        """Fetch the consent-filtered team for a single resource."""
        return (
            marketplace_provider_resources_team_list.sync(
                client=self.waldur_rest_client, uuid=resource_uuid, has_consent=True
            )
            or []
        )

    def _get_project_wide_consented_team(self, resource: WaldurResource) -> list[ProjectUser]:
        """Return the union of consented teams across the project's federated resources.

        Used for shared-project backends: a user must remain a member of the shared
        backend project while they have consented to at least one offering that has a
        resource in the source project. Falls back to the single resource's consented
        team if the sibling resources cannot be listed (e.g. the agent token cannot see
        offerings owned by another service provider).
        """
        project_uuid = present(resource.project_uuid, "resource.project_uuid")
        own_uuid = present(resource.uuid, "resource.uuid")
        try:
            project_resources = marketplace_provider_resources_list.sync_all(
                client=self.waldur_rest_client,
                project_uuid=project_uuid,
                state=self.resource_backend.handled_resource_states,
                field=[ResourceFieldEnum.UUID, ResourceFieldEnum.PROJECT_UUID],
            )
        except Exception:
            logger.exception(
                "Could not list resources for project %s; falling back to the "
                "single-resource consented team",
                project_uuid,
            )
            return self._fetch_consented_team(own_uuid)

        resource_uuids = {
            project_resource.uuid
            for project_resource in project_resources
            if project_resource.uuid
        }
        resource_uuids.add(own_uuid)

        merged: dict[str, ProjectUser] = {}
        own_member_keys: set[str] = set()
        own_team_fetched = False
        for resource_uuid in resource_uuids:
            try:
                team = self._fetch_consented_team(resource_uuid)
            except Exception:
                logger.exception("Could not fetch consented team for resource %s", resource_uuid)
                continue
            is_own_resource = resource_uuid == own_uuid
            if is_own_resource:
                own_team_fetched = True
            for member in team:
                if member.uuid:
                    key: str | None = member.uuid.hex
                elif member.username:
                    key = member.username
                else:
                    key = None
                if key is not None:
                    merged[key] = member
                    if is_own_resource:
                        own_member_keys.add(key)

        # Members kept only because they consented to a sibling offering, not to this
        # one. In the shared Waldur B project they gain access to this offering's
        # resource without its consent — a fragile, over-provisioning scenario worth
        # surfacing to log aggregation.
        retained_via_sibling = sorted(
            member.username
            for key, member in merged.items()
            if key not in own_member_keys and member.username
        )
        if own_team_fetched and retained_via_sibling:
            logger.info(
                "federation.shared_project.retained_via_sibling",
                project_uuid=project_uuid,
                offering_uuid=self.offering.api_uuid,
                sibling_resource_count=len(resource_uuids) - 1,
                retained_count=len(retained_via_sibling),
                retained_users=retained_via_sibling,
            )
        return list(merged.values())

    def _group_resource_usernames(
        self,
        waldur_resource: WaldurResource,
        backend_resource_info: BackendResourceInfo,
        offering_users: list[OfferingUser],
    ) -> tuple[
        set[str],
        set[str],
        set[str],
        dict[str, str],
        dict[str, str],
        dict[str, str],
        dict[str, dict],
        dict[str, OfferingUserState],
    ]:
        """Group resource usernames into existing, stale, and new sets.

        Compares the backend's current user list against the Waldur team
        to determine which users need to be added or removed.

        Returns:
            An 8-tuple of:
            - existing_usernames: users present in both the Waldur team and the backend
            - stale_usernames: users on the backend but no longer in the Waldur team
            - new_usernames: users in the Waldur team but not yet on the backend
            - user_roles: mapping of username to role name
            - user_emails: mapping of username to email address
            - user_cuids: mapping of sync username to CUID for identity resolution
            - user_attributes: mapping of sync username to profile attributes
            - offering_user_states: mapping of sync username to OfferingUserState

        When the backend uses identity-bridge resolution, sync usernames are CUIDs
        (ProjectUser.username). Otherwise they are offering usernames.
        """
        logger.info("Fetching new, existing and stale resource users")
        usernames: list[str] = backend_resource_info.users
        local_usernames = set(usernames)
        logger.info(
            "The usernames from the backend (%s): %s",
            len(local_usernames),
            ", ".join(local_usernames),
        )

        # Some backends (e.g. rancher-kc-crd) don't have a single flat
        # membership list per Resource -- membership lives at a finer scope
        # (per ResourceProject) and is already fully reconciled by
        # pull_resource before this method runs. Diffing such a backend's
        # reported members against the flat Waldur Project team produces
        # bogus "new"/"stale" signals for anyone whose access is scoped
        # below the Resource level. Backends opt out via this flag rather
        # than have every member outside the flat team misreported as stale.
        #
        # `is True` (not plain truthiness) deliberately: resource_backend is
        # a bare mock.Mock() in a lot of tests, and any unset attribute
        # access on a Mock auto-vivifies a truthy child Mock rather than
        # raising or returning the getattr default -- plain truthiness would
        # silently flip this branch on for every such test.
        if getattr(self.resource_backend, "skip_resource_team_diff", False) is True:
            logger.info(
                "Backend for resource %s (%s) manages membership independently "
                "of the flat Waldur Project team; skipping the team-vs-backend "
                "membership diff",
                waldur_resource.backend_id,
                waldur_resource.uuid,
            )
            user_attributes = self._build_user_attributes_mapping(offering_users)
            offering_user_states = {ou.username: ou.state for ou in offering_users if ou.username}
            return (
                local_usernames,
                set(),
                set(),
                {},
                {},
                {},
                user_attributes,
                offering_user_states,
            )

        use_identity_bridge = (
            getattr(self.resource_backend, "user_resolve_method", None) == "identity_bridge"
        )
        fetch_consented_users_only = getattr(
            self.resource_backend, "fetch_consented_users_only", False
        )

        # Offering users sync
        # The service fetches offering users from Waldur and pushes them to the cluster
        # If an offering user is not in the team anymore, it will be removed from the backend
        team: list[ProjectUser] = self._get_waldur_resource_team(
            waldur_resource, has_consent=True if fetch_consented_users_only else UNSET
        )

        offering_user_usernames = {
            offering_user.username for offering_user in offering_users if offering_user.username
        }

        if use_identity_bridge:
            # Federation (Waldur↔Waldur): compare using CUID (ProjectUser.username),
            # which is stable across instances and matches what identity-bridge backends
            # report via pull_resources. Offering usernames are provider-local posix
            # accounts and must not be used as the membership diff key.
            resource_usernames = {user.username for user in team if user.username}
            user_roles = {user.username: user.role for user in team if user.username and user.role}
            user_emails = {
                offering_user.user_username: offering_user.user_email
                for offering_user in offering_users
                if offering_user.user_username and isinstance(offering_user.user_email, str)
            }
        else:
            resource_usernames = {
                user.offering_user_username for user in team if user.offering_user_username
            }
            user_roles = {
                user.offering_user_username: user.role
                for user in team
                if user.offering_user_username and user.role
            }
            user_emails = {
                offering_user.username: offering_user.user_email
                for offering_user in offering_users
                if offering_user.username and isinstance(offering_user.user_email, str)
            }
        logger.info(
            "Resource team usernames (%s): %s",
            len(resource_usernames),
            ", ".join(str(u) for u in resource_usernames),
        )

        logger.info("Number of offering user usernames: %s", len(offering_user_usernames))

        # A team member whose offering user carries no username cannot be provisioned:
        # every backend keys on that username, so the person simply never appears in the
        # diff above. Left unsaid that is invisible from both ends -- they hold a
        # resource in state OK and see it in the portal, while the backend never heard of
        # them. The usual cause is the offering's ``username_generation_policy`` being
        # left at the default ``service_provider``, which returns an empty username and
        # waits for the provider to assign one by hand.
        #
        # Identity-bridge mode keys the diff on the CUID (``user.username``) instead --
        # see ``resource_usernames`` above -- so an empty ``offering_user_username`` there
        # is the normal, provisioned case, not a skip. Checking it here would flag every
        # federated member on every pass with a message that is simply false for them.
        if not use_identity_bridge:
            unnamed_members = sorted(
                user.username for user in team if user.username and not user.offering_user_username
            )
            if unnamed_members:
                logger.debug(
                    "%s team member(s) of resource %s have no offering user username and were "
                    "skipped: %s. Assign them a username, or set the offering's "
                    "username_generation_policy so usernames are generated automatically.",
                    len(unnamed_members),
                    waldur_resource.backend_id,
                    ", ".join(unnamed_members),
                )

        existing_usernames: set[str] = resource_usernames & local_usernames
        logger.info(
            "Resource existing usernames (%s): %s",
            len(existing_usernames),
            ", ".join(existing_usernames),
        )

        new_usernames: set[str] = resource_usernames - local_usernames
        logger.info("Resource new usernames (%s): %s", len(new_usernames), ", ".join(new_usernames))

        # Any backend user no longer present in the resource team is stale and must be
        # removed. Intersecting with offering_user_usernames here would leak users who
        # left all their projects: their offering user drops out of the (state-filtered,
        # offering-wide) offering_users list, so they would never be flagged for removal
        # even though the backend still reports them.
        stale_usernames: set[str] = local_usernames - resource_usernames

        # Service and course accounts are not project-team members, so the diff above
        # always flags them. Their lifecycle belongs to the service/course account sync;
        # removing them here would cancel their jobs every pass (full sync re-adds them
        # right after; the event-driven paths never do).
        if stale_usernames:
            try:
                account_usernames = self._resource_account_usernames(waldur_resource)
            except Exception as exc:
                # Without the account list, any stale user could be one of them. Skipping
                # removals for one pass is harmless; cancelling an account's jobs is not.
                logger.warning(
                    "Unable to list service/course accounts for resource %s, "
                    "skipping stale user removal this pass: %s",
                    waldur_resource.backend_id,
                    exc,
                )
                stale_usernames = set()
            else:
                stale_usernames -= account_usernames

        # Identity-bridge / federation keys the diff on CUIDs, not offering
        # usernames, so the known-username intersection would be empty there.
        # Leave that path on the default (remove-all-extras) behaviour.
        if (
            stale_usernames
            and self.offering.preserve_unmanaged_backend_users
            and not use_identity_bridge
        ):
            candidates = set(stale_usernames)
            used_known_fetch_fallback = False
            if self._known_offering_usernames_fetch_failed:
                stale_usernames &= offering_user_usernames
                used_known_fetch_fallback = True
            else:
                try:
                    known_usernames = self._get_known_offering_usernames()
                except Exception as exc:
                    self._known_offering_usernames_fetch_failed = True
                    stale_usernames &= offering_user_usernames
                    used_known_fetch_fallback = True
                    logger.error(
                        "Unable to fetch unfiltered offering-user list for offering %s, "
                        "using confirmed-managed removals only for resource %s this cycle: %s",
                        self.offering.uuid,
                        waldur_resource.backend_id,
                        exc,
                        exc_info=True,
                    )
                else:
                    unmanaged = stale_usernames - known_usernames
                    stale_usernames &= known_usernames
                    if unmanaged:
                        logger.info(
                            "Preserving %s backend user(s) unknown to Waldur on resource %s: %s",
                            len(unmanaged),
                            waldur_resource.backend_id,
                            ", ".join(sorted(unmanaged)),
                        )
            if used_known_fetch_fallback:
                deferred = candidates - stale_usernames
                if deferred:
                    logger.error(
                        "Deferring removal of %d backend user(s) on resource %s "
                        "(unfiltered offering-user list unavailable): %s",
                        len(deferred),
                        waldur_resource.backend_id,
                        ", ".join(sorted(deferred)),
                    )
        logger.info(
            "Resource stale usernames (%s): %s", len(stale_usernames), ", ".join(stale_usernames)
        )

        # Build user_cuids mapping for backends that need the CUID for identity resolution.
        if use_identity_bridge:
            user_cuids = {user.username: user.username for user in team if user.username}
        else:
            user_cuids = {
                user.offering_user_username: user.username
                for user in team
                if user.offering_user_username and user.username
            }

        user_attributes = self._build_user_attributes_mapping(offering_users)
        if use_identity_bridge:
            user_attributes = {
                offering_user.user_username: attrs
                for offering_user in offering_users
                if offering_user.user_username
                and offering_user.username
                and (attrs := user_attributes.get(offering_user.username))
            }

        if use_identity_bridge:
            offering_user_states = {
                offering_user.user_username: offering_user.state
                for offering_user in offering_users
                if offering_user.user_username and hasattr(offering_user, "state")
            }
        else:
            offering_user_states = {ou.username: ou.state for ou in offering_users if ou.username}

        return (
            existing_usernames,
            stale_usernames,
            new_usernames,
            user_roles,
            user_emails,
            user_cuids,
            user_attributes,
            offering_user_states,
        )

    def _sync_resource_users(
        self,
        waldur_resource: WaldurResource,
        backend_resource_info: BackendResourceInfo,
        offering_users: list[OfferingUser],
    ) -> set[str]:
        """Sync users for the resource between Waldur and the site.

        Users the backend failed to add or remove (reported through the
        ``failed`` attribute of the backend's result) are logged at ERROR with
        their cause and retried on the next pass. They do not mark the resource
        ERRED and do not hold back ``last_sync``: one member's problem is not a
        failure of an allocation that works for everyone else.

        return: the actual resource usernames (existing + added)
        """
        logger.info("Syncing user list for resource %s", waldur_resource.name)

        (
            existing_usernames,
            stale_usernames,
            new_usernames,
            user_roles,
            user_emails,
            user_cuids,
            user_attributes,
            offering_user_states,
        ) = self._group_resource_usernames(waldur_resource, backend_resource_info, offering_users)

        if waldur_resource.restrict_member_access:
            # The idea is to remove the existing associations in both sides
            # and avoid creation of new associations
            logger.info(
                "Resource is restricted for members, removing all the existing associations"
            )

            removed_usernames = self.resource_backend.remove_users_from_resource(
                waldur_resource,
                existing_usernames,
                user_cuids=user_cuids,
                user_roles=user_roles,
            )
            self._log_user_sync_failures(waldur_resource, set(), removed_usernames)
            return set()

        added_usernames = self.resource_backend.add_users_to_resource(
            waldur_resource,
            new_usernames,
            homedir_umask=self.offering.backend_settings.get("default_homedir_umask", "0077"),
            user_roles=user_roles,
            user_emails=user_emails,
            user_cuids=user_cuids,
            user_attributes=user_attributes,
            offering_user_states=offering_user_states,
        )

        removed_usernames = self.resource_backend.remove_users_from_resource(
            waldur_resource,
            stale_usernames,
            user_cuids=user_cuids,
            user_roles=user_roles,
        )
        # Logged before the steps below so a later error cannot lose them.
        self._log_user_sync_failures(waldur_resource, added_usernames, removed_usernames)
        self._release_departed_users(
            self._confirmed_removals(stale_usernames, removed_usernames, waldur_resource)
        )

        self.resource_backend.process_existing_users(existing_usernames)

        self.resource_backend.reconcile_existing_user_roles(
            waldur_resource,
            existing_usernames,
            user_roles,
            user_cuids,
        )

        # After the members: an assignee has to be a provisioned member before the
        # backend can act for them.
        try:
            resource_api_keys.sync_key_assignees(
                self.waldur_rest_client, self.resource_backend, waldur_resource, offering_users
            )
        except Exception:
            logger.exception(
                "Unable to sync the API key assignees of resource %s (%s)",
                waldur_resource.name,
                waldur_resource.backend_id,
            )

        # After the members: the backend creates an account, and its password,
        # when it adds a member.
        try:
            self._push_initial_passwords(existing_usernames | added_usernames)
        except Exception:
            logger.exception(
                "Unable to store the initial passwords of resource %s (%s) in Waldur",
                waldur_resource.name,
                waldur_resource.backend_id,
            )

        self._report_membership_sync_statuses(waldur_resource)

        return existing_usernames | added_usernames

    def _push_initial_passwords(self, members: set[str]) -> None:
        """Hand Waldur the initial passwords of ``members`` it does not hold yet."""
        if not members or not initial_passwords.wants_initial_passwords(self.resource_backend):
            return
        if self._initial_passwords_waiting is None:
            # Taken before listing: if the listing fails, the rest of the pass
            # does not repeat it for every resource.
            self._initial_passwords_waiting = {}
            self._initial_passwords_waiting = (
                initial_passwords.waiting_offering_users(
                    self.waldur_rest_client, str(self.offering.uuid)
                )
                or {}
            )
        initial_passwords.push_initial_passwords(
            self.waldur_rest_client,
            self.resource_backend,
            self._initial_passwords_waiting,
            members,
        )

    def _log_user_sync_failures(
        self,
        waldur_resource: WaldurResource,
        added_usernames: Collection[str],
        removed_usernames: Collection[str],
    ) -> None:
        """Log the users the backend failed to add or remove, with the cause.

        Only logged: the users are retried on the next pass and the resource
        state is left alone. Backends whose results carry no ``failed`` mapping
        (their own add/remove implementations) report nothing here.
        """
        clauses = [
            clause
            for verb, result in (("add", added_usernames), ("remove", removed_usernames))
            if (clause := _describe_failed_users(verb, getattr(result, "failed", None)))
        ]
        if clauses:
            logger.error(
                "User sync for resource %s (%s) is incomplete: %s",
                waldur_resource.name,
                waldur_resource.backend_id,
                "; ".join(clauses),
            )

    def _report_membership_sync_statuses(self, waldur_resource: WaldurResource) -> None:
        """Post the backend's per-grant sync report to Waldur, if any.

        Best-effort: skipped when the offering has not opted in via the
        enable_membership_sync_status plugin option or the backend does
        not implement get_membership_sync_report; failures are logged,
        never fatal to the sync cycle.
        """
        plugin_options = getattr(waldur_resource, "offering_plugin_options", None)
        props = getattr(plugin_options, "additional_properties", None)
        if not (isinstance(props, dict) and props.get("enable_membership_sync_status")):
            return
        try:
            report = self.resource_backend.get_membership_sync_report(waldur_resource)
        except Exception as exc:
            logger.warning(
                "Unable to build membership sync report for %s: %s",
                waldur_resource.uuid,
                exc,
            )
            return
        if report is None:
            return
        try:
            response = marketplace_provider_resources_set_membership_sync_statuses.sync_detailed(
                present(waldur_resource.uuid, "resource.uuid"),
                client=self.waldur_rest_client,
                body=MemberSyncStatusReportRequest.from_dict({"statuses": report}),
            )
            result = response.parsed
            if isinstance(result, MemberSyncStatusReportResult):
                logger.info(
                    "Reported %s membership sync statuses for %s (skipped: %s)",
                    result.stored,
                    waldur_resource.name,
                    result.skipped or "none",
                )
            else:
                logger.warning(
                    "Membership sync status report for %s rejected: HTTP %s %s",
                    waldur_resource.name,
                    response.status_code,
                    getattr(result, "detail", ""),
                )
        except Exception as exc:
            logger.warning(
                "Unable to report membership sync statuses for %s: %s",
                waldur_resource.name,
                exc,
            )

    def process_resource_user_sync(self, resource_uuid: str) -> None:
        """Perform full user synchronization for a single resource.

        Resource-scoped sibling of process_project_user_sync, driven by
        the resource_uuid field the resource-level resync trigger adds
        to the USER_ROLE message.
        """
        logger.info("Processing sync of all users for resource %s", resource_uuid)
        normalized = resource_uuid.replace("-", "")
        resources = [
            resource
            for resource in self._get_waldur_resources()
            if resource.uuid and resource.uuid.hex == normalized
        ]
        if not resources:
            logger.warning(
                "Resource %s not found under offering %s, skipping sync",
                resource_uuid,
                self.offering.name,
            )
            return
        resource_report = self.resource_backend.pull_resources(resources, include_usage=False)
        offering_users = self._refresh_local_offering_users()
        self._sync_user_profiles_to_backend(offering_users)
        for waldur_resource, backend_resource_info in resource_report.values():
            try:
                self._sync_resource_users(waldur_resource, backend_resource_info, offering_users)
            except Exception as exc:
                logger.error(
                    "Unable to sync resource %s (%s), error: %s",
                    waldur_resource.name,
                    waldur_resource.backend_id,
                    exc,
                )

    def reconcile_resource_statuses(self) -> None:
        """Re-apply every resource's paused/downscaled/restored status on the backend.

        Event mode applies a status change when its resource message arrives; this
        pass catches a message that was lost or failed. Each resource is re-read just
        before it is applied, so a flag the message worker applied meanwhile is not
        overwritten with the listing's older value, and a resource that left the
        handled states since the listing is skipped. One failure is logged and the
        rest still run; it never marks a resource ERRED — the membership path owns
        that. The liveness heartbeat is touched per resource so a long pass cannot
        outlive the probe window.
        """
        waldur_resources = self._get_waldur_resources()
        logger.info(
            "Reconciling the status of %d resource(s) of offering %s",
            len(waldur_resources),
            self.offering.name,
        )
        for listed in waldur_resources:
            touch_heartbeat()
            try:
                waldur_resource = marketplace_provider_resources_retrieve.sync(
                    uuid=present(listed.uuid, "resource.uuid"), client=self.waldur_rest_client
                )
                if waldur_resource.state not in self.resource_backend.handled_resource_states:
                    logger.info(
                        "Resource %s (%s) is now %s, skipping its status reconciliation",
                        listed.name,
                        listed.backend_id,
                        waldur_resource.state,
                    )
                    continue
                self._sync_resource_status(waldur_resource)
            except Exception:
                logger.exception(
                    "Unable to reconcile the status of resource %s (%s)",
                    listed.name,
                    listed.backend_id,
                )

    def _sync_resource_status(self, waldur_resource: WaldurResource) -> None:
        """Syncs resource status between Waldur and the backend."""
        logger.info(
            "Syncing resource status for resource %s (%s)",
            waldur_resource.name,
            waldur_resource.backend_id,
        )
        backend_id = present(waldur_resource.backend_id, "resource.backend_id")
        owner = utils.resource_uuid_kwargs(self.resource_backend, waldur_resource)
        if waldur_resource.paused:
            logger.info("Resource pausing is requested, processing it")
            pausing_done = self.resource_backend.pause_resource(
                backend_id, **owner
            )
            if pausing_done:
                logger.info("Pausing is successfully completed")
            else:
                logger.warning("Pausing is not done")
        elif waldur_resource.downscaled:
            logger.info("Resource downscaling is requested, processing it")
            downscaling_done = self.resource_backend.downscale_resource(
                backend_id, **owner
            )
            if downscaling_done:
                logger.info("Downscaling is successfully completed")
            else:
                logger.warning("Downscaling is not done")
        else:
            logger.info(
                "The resource is not downscaled or paused, resetting the QoS to the default one"
            )
            restoring_done = self.resource_backend.restore_resource(
                backend_id, **owner
            )
            if restoring_done:
                logger.info("Restoring is successfully completed")
            else:
                logger.info("Restoring is skipped")

        resource_metadata = self.resource_backend.get_resource_metadata(backend_id)
        if resource_metadata is None:
            # The backend writes the metadata itself and cannot rebuild it from
            # the backend ID; overwriting would erase what it wrote.
            return
        # Waldur saves the whole resource on every set_backend_metadata, so a
        # steady-state cycle would rewrite each resource for nothing. The
        # membership fetch always requests backend_metadata; a resource that
        # arrives without it (Unset) is written rather than guessed about.
        current_metadata = waldur_resource.backend_metadata
        if (
            not isinstance(current_metadata, Unset)
            and current_metadata.to_dict() == resource_metadata
        ):
            logger.info(
                "Backend metadata of resource %s (%s) is unchanged, skipping the update",
                waldur_resource.name,
                waldur_resource.backend_id,
            )
            return
        marketplace_provider_resources_set_backend_metadata.sync(
            uuid=present(waldur_resource.uuid, "resource.uuid"),
            client=self.waldur_rest_client,
            body=ResourceBackendMetadataRequest(
                backend_metadata=ResourceBackendMetadataRequestBackendMetadata.from_dict(
                    resource_metadata
                )
            ),
        )

    def _sync_resource_limits(self, waldur_resource: WaldurResource) -> None:
        """Syncs resource limits between Waldur and the backend."""
        self.resource_backend.sync_resource_limits(waldur_resource, self.waldur_rest_client)

    # TODO: adapt for RabbitMQ-based processing
    # introduce new event and add support for the event in the agent
    def _sync_resource_user_limits(
        self, waldur_resource: WaldurResource, usernames: set[str]
    ) -> None:
        logger.info(
            "Synching resource user limits for resource %s (%s)",
            waldur_resource.name,
            waldur_resource.backend_id,
        )
        if waldur_resource.restrict_member_access:
            logger.info("Resource is restricted for members, skipping user limits setup")
            return

        backend_id = present(waldur_resource.backend_id, "resource.backend_id")
        backend_user_limits = self.resource_backend.get_resource_user_limits(backend_id)

        # Fetch all user limits for the resource in a single API call
        all_user_limits = component_user_usage_limits_list.sync_all(
            client=self.waldur_rest_client,
            resource_uuid=present(waldur_resource.uuid, "resource.uuid"),
        )

        # Group limits by username (the API model uses `user` for the username string)
        limits_by_username: dict[str, dict[str, int]] = {}
        for user_limit in all_user_limits:
            limit_username = user_limit.user
            if limit_username not in limits_by_username:
                limits_by_username[limit_username] = {}
            limits_by_username[limit_username][user_limit.component_type] = int(
                float(present(user_limit.limit, "user_limit.limit"))
            )

        for username in usernames:
            try:
                user_component_limits = limits_by_username.get(username)
                if user_component_limits is None:
                    existing_user_limits = backend_user_limits.get(username)
                    logger.debug("The limits for user %s are not set in Waldur", username)
                    if not existing_user_limits:
                        continue
                    logger.info("Unsetting the existing limits %s", existing_user_limits)
                    user_component_limits = {}
                self.resource_backend.set_resource_user_limits(
                    backend_id, username, user_component_limits
                )
            except Exception as exc:
                logger.error(
                    "Unable to set user %s limits for resource %s (%s), reason: %s",
                    username,
                    waldur_resource.name,
                    waldur_resource.backend_id,
                    exc,
                )

    def _is_own_waldur_api_error(self, e: Exception) -> bool:
        """Whether this is a client error (4xx) from this agent's own Waldur API.

        Waldur-to-Waldur backends talk to a remote Waldur with the same client
        library, so the status alone is not enough: the response must come from
        this client's base URL, and not from a remote Waldur the backend declares
        (which may share the origin, e.g. served under a path or on loopback).
        3xx (e.g. an http->https redirect) and transient errors are not "own".
        """
        if not isinstance(e, UnexpectedStatus):
            return False
        if not HTTPStatus.BAD_REQUEST <= e.status_code < HTTPStatus.INTERNAL_SERVER_ERROR:
            return False
        if e.status_code == HTTPStatus.TOO_MANY_REQUESTS:
            return False
        try:
            own_base = self.waldur_rest_client.get_httpx_client().base_url
        except Exception:
            return False
        error_url = httpx.URL(str(e.url))
        remote_bases = []
        remote_base_urls = getattr(self.resource_backend, "remote_waldur_base_urls", None)
        if callable(remote_base_urls):
            remote_bases = [httpx.URL(url) for url in remote_base_urls()]
        if any(_url_is_under(error_url, remote) for remote in remote_bases):
            return False
        return _url_is_under(error_url, own_base)

    def _sync_resource(
        self,
        waldur_resource: WaldurResource,
        backend_resource_info: BackendResourceInfo,
        offering_users: list[OfferingUser],
    ) -> None:
        """Run every sync step for one resource.

        ERRED is reserved for backend failures. A step that fails because this
        Waldur's own API refused a request (a 4xx on reading per-user limits,
        listing service accounts, syncing end dates, ...) is skipped and logged;
        the remaining steps still run and the resource state is left alone. Any
        other exception — a backend error, or a remote Waldur's error for
        Waldur-to-Waldur backends — propagates and marks the resource ERRED.

        An ERRED resource is set back to OK once every backend step ran, even
        if bookkeeping was skipped. last_sync is refreshed only when every step
        ran, so it does not claim a sync that was partial.
        """
        skipped_steps: list[str] = []

        def run_step(step_name: str, func: Callable[..., Any], *args: Any) -> tuple[bool, Any]:  # noqa: ANN401
            try:
                return True, func(*args)
            except UnexpectedStatus as e:
                if not self._is_own_waldur_api_error(e):
                    raise
                skipped_steps.append(step_name)
                logger.error(
                    "Waldur API error during %s for resource %s (%s), skipping the step "
                    "and keeping the resource state: %s",
                    step_name,
                    waldur_resource.name,
                    waldur_resource.backend_id,
                    e,
                )
                return False, None

        project_fetched, source_project = run_step(
            "source project fetch", self._fetch_source_project, waldur_resource
        )
        if project_fetched:
            run_step(
                "project sync",
                self.resource_backend.sync_resource_project,
                waldur_resource,
                source_project,
            )
            run_step(
                "project end date sync",
                self.resource_backend.sync_project_end_date,
                waldur_resource,
                self.waldur_rest_client,
                source_project,
            )
        users_synced, resource_usernames = run_step(
            "user sync",
            self._sync_resource_users,
            waldur_resource,
            backend_resource_info,
            offering_users,
        )
        run_step("service account sync", self._sync_resource_service_accounts, waldur_resource)
        run_step("course account sync", self._sync_resource_course_accounts, waldur_resource)
        run_step("status sync", self._sync_resource_status, waldur_resource)
        run_step(
            "resource end date sync",
            self.resource_backend.sync_resource_end_date,
            waldur_resource,
            self.waldur_rest_client,
        )
        run_step(
            "effective id sync",
            self.resource_backend.sync_resource_effective_id,
            waldur_resource,
            self.waldur_rest_client,
        )
        run_step("limits sync", self._sync_resource_limits, waldur_resource)
        if users_synced:
            run_step(
                "user limits sync",
                self._sync_resource_user_limits,
                waldur_resource,
                resource_usernames,
            )

        if skipped_steps:
            logger.warning(
                "Resource %s (%s) synced partially, skipped: %s; not refreshing last sync",
                waldur_resource.name,
                waldur_resource.backend_id,
                ", ".join(skipped_steps),
            )
        else:
            logger.info(
                "Refreshing resource %s (%s) last sync",
                waldur_resource.name,
                waldur_resource.backend_id,
            )
            marketplace_provider_resources_refresh_last_sync.sync_detailed(
                uuid=present(waldur_resource.uuid, "resource.uuid"),
                client=self.waldur_rest_client,
            )
        # Every backend step ran (a backend failure would have raised), so a
        # resource erred by an earlier cycle is healthy again even if some
        # Waldur-side bookkeeping was skipped.
        if waldur_resource.state == ResourceState.ERRED:
            logger.info(
                "Setting resource %s (%s) state to OK",
                waldur_resource.name,
                waldur_resource.backend_id,
            )
            marketplace_provider_resources_set_as_ok.sync_detailed(
                uuid=present(waldur_resource.uuid, "resource.uuid"),
                client=self.waldur_rest_client,
            )

    def _process_resources(
        self,
        resource_report: dict[str, tuple[WaldurResource, BackendResourceInfo]],
    ) -> None:
        """Sync status and membership data for the resource."""
        # Fetch offering users
        offering_users = self._refresh_local_offering_users()
        self._sync_user_profiles_to_backend(offering_users)

        # Pull backend-assigned usernames (e.g., from Waldur B offering users)
        if (
            self.offering.username_reconciliation_enabled
            and self.resource_backend.sync_offering_user_usernames(
                self.offering.uuid, self.waldur_rest_client
            )
        ):
            offering_users = self._get_waldur_offering_users()

        for index, (waldur_resource, backend_resource_info) in enumerate(resource_report.values()):
            if index % _HEARTBEAT_BATCH_SIZE == 0:
                touch_heartbeat()
            try:
                self._sync_resource(waldur_resource, backend_resource_info, offering_users)
            except Exception as e:
                if _is_transient_waldur_api_error(e):
                    # Handle transient Waldur API errors.
                    logger.warning(
                        "Transient Waldur API error while processing allocation %s, "
                        "keeping resource state unchanged: %s",
                        waldur_resource.backend_id,
                        e,
                    )
                    continue
                if self._is_own_waldur_api_error(e):
                    logger.error(
                        "Waldur API error while processing allocation %s, "
                        "keeping resource state unchanged: %s",
                        waldur_resource.backend_id,
                        e,
                    )
                    continue
                logger.exception(
                    "Error while processing allocation %s: %s",
                    waldur_resource.backend_id,
                    e,
                )
                error_message, error_traceback = utils.format_waldur_error_details(
                    e, self.expose_backend_error_details
                )
                utils.mark_waldur_resources_as_erred(
                    self.waldur_rest_client,
                    [waldur_resource],
                    error_details={
                        "error_message": error_message,
                        "error_traceback": error_traceback,
                    },
                )

    def process_account_creation(self, account_username: str, account_type: AccountType) -> None:
        """Process service or course account creation."""
        # Offering-scoped listing returns every account under the offering;
        # match the one we were notified about by username client-side.
        if account_type == AccountType.SERVICE_ACCOUNT:
            offering_accounts: list = self._offering_project_service_accounts()
        else:
            offering_accounts = self._offering_course_accounts()
        accounts = [
            account for account in offering_accounts if account.username == account_username
        ]

        if len(accounts) == 0:
            logger.info(
                "No %s accounts found with username %s, skipping processing for offering %s (%s)",
                account_type.value,
                account_username,
                self.offering.uuid,
                self.offering.name,
            )
            return

        account: ProjectServiceAccount | CourseAccount = accounts[0]
        resources = self._get_waldur_resources(account.project_uuid.hex)
        for resource in resources:
            try:
                self.resource_backend.add_users_to_resource(resource, {account_username})
            except BackendError as e:
                logger.error(
                    "Unable to add the account %s to resource %s, reason: %s",
                    account_username,
                    resource.backend_id,
                    e,
                )

    def process_account_removal(self, account_username: str, project_uuid: str) -> None:
        """Process course account removal."""
        resources = self._get_waldur_resources(project_uuid)
        for resource in resources:
            try:
                self.resource_backend.remove_users_from_resource(resource, {account_username})
            except BackendError as e:
                logger.error(
                    "Unable to remove the account %s from resource %s, reason: %s",
                    account_username,
                    resource.backend_id,
                    e,
                )


def _month_figure(amounts: list, summed: bool) -> float:
    """What a component's rows for one month add up to.

    A plan switch inside the month leaves one row per plan. For a usage-billed
    component Waldur takes a report as the month's total and keeps the remainder on
    the current plan's row, so the month is their sum; for any other component it
    writes the full amount to each row, so the latest (largest) one is the figure.
    """
    return sum(amounts) if summed else max(amounts)


def _summed_types(waldur_components: list | None) -> set | None:
    """Component types whose rows sum to the month's figure (see _month_figure).

    Usage-billed ones, and those whose billing type is not known here, which are
    taken as usage-billed. None when the offering's components are not known.
    """
    if waldur_components is None:
        return None
    return {
        component.type_
        for component in waldur_components
        if isinstance(getattr(component, "type_", None), str)
        and (
            isinstance(getattr(component, "billing_type", UNSET), type(UNSET))
            or component.billing_type == BillingTypeEnum.USAGE
        )
    }


# Past billing periods a resource needs nothing more for in this process: an
# accrued component closed at the month's end, or a past-month write Waldur refused
# because that month's invoice can no longer change. Rebuilt on restart.
_SETTLED_PAST_PERIODS: set = set()
# Months back a settled period is remembered for; older ones are never reported.
_SETTLED_MONTHS_KEPT = 13


def _settle_past_period(resource_uuid: str, year: int, month: int) -> None:
    _SETTLED_PAST_PERIODS.add((resource_uuid, year, month))
    oldest = max(y * 12 + m for _, y, m in _SETTLED_PAST_PERIODS) - _SETTLED_MONTHS_KEPT
    for stale in [k for k in _SETTLED_PAST_PERIODS if k[1] * 12 + k[2] < oldest]:
        _SETTLED_PAST_PERIODS.discard(stale)


@dataclass
class _Accrued:
    """What accruing a period's levels produced, for the submission."""

    # The totals to report: accrued components' new totals, the others as they came.
    totals: dict
    # The new checkpoint of each accrued component reported.
    descriptions: dict = field(default_factory=dict)
    # The period's usage rows as read, for the submission to reuse.
    rows: list | None = None
    # Accrued components whose checkpoint has to be written this pass.
    forced: set = field(default_factory=set)
    # Accrued components left out on purpose: closed, or not measured.
    omitted: set = field(default_factory=set)


class OfferingReportProcessor(OfferingBaseProcessor):
    """Processor for collecting and reporting usage data from backends to Waldur.

    This processor handles the collection of resource usage data from backend
    systems and reports it to Waldur for billing and monitoring purposes.
    It processes both total resource usage and per-user usage breakdowns.

    Key responsibilities:
    - Collect usage data from backend systems for all resources
    - Validate usage data for anomalies (decreasing usage patterns)
    - Report total resource usage to Waldur marketplace
    - Report per-user usage breakdowns for detailed billing
    - Handle error cases and mark resources as erred when backend data is missing
    - Implement retry logic for transient failures

    The processor includes anomaly detection to prevent reporting usage data
    that appears to have decreased from previous reports, which typically
    indicates a data collection error. By default a single decreasing
    component blocks the whole payload. Set
    ``omit_anomalous_usage_components`` on the offering to omit only the
    decreasing components and still report the rest.

    Supports multi-period reporting: by default reports both the current month
    and the previous month. Controlled by ``reporting_periods`` (default 1
    in the constructor for backward compatibility; the agent passes the
    configured value, which defaults to 2).
    """

    BACKEND_TYPE_KEY = "reporting_backend"

    def __init__(
        self,
        offering: structures.Offering,
        waldur_rest_client: utils.AuthenticatedClient,
        timezone: str = "",
        resource_backend: BaseBackend | None = None,
        resource_backend_version: str | None = None,
        reporting_periods: int = 1,
        expose_backend_error_details: bool = True,
        api_key_final_report_days: int = resource_api_keys.FINAL_REPORT_DAYS,
    ) -> None:
        """Initialize the report processor.

        Args:
            offering: The offering configuration to process.
            waldur_rest_client: HTTP Client for Waldur API.
            timezone: Timezone for billing period calculations.
            resource_backend: Backend instance for resource operations.
            resource_backend_version: Version of the resource backend.
            reporting_periods: Number of billing periods to report
                (1 = current month only, 2 = current + previous).
            expose_backend_error_details: Whether to forward raw exception
                details to Waldur when marking objects as ERRED.
            api_key_final_report_days: Days into a month during which each API
                key's usage for the previous month is reported once more.
        """
        super().__init__(
            offering,
            waldur_rest_client,
            timezone,
            resource_backend=resource_backend,
            resource_backend_version=resource_backend_version,
            expose_backend_error_details=expose_backend_error_details,
        )
        self.reporting_periods = reporting_periods
        self.api_key_final_report_days = api_key_final_report_days

    @staticmethod
    def _compute_reporting_periods(
        current_time: datetime.datetime, num_periods: int
    ) -> list[tuple[int, int, bool]]:
        """Compute the list of (year, month, is_current) billing periods.

        Returns periods oldest-first so that the current month is processed last.

        Args:
            current_time: A datetime with `year` and `month` attributes.
            num_periods: Number of periods to report (1 = current only).

        Returns:
            List of (year, month, is_current_month) tuples, oldest first.
        """
        periods: list[tuple[int, int, bool]] = []
        year = current_time.year
        month = current_time.month

        for i in range(num_periods):
            is_current = i == 0
            periods.append((year, month, is_current))
            # Move to previous month
            month -= 1
            if month < 1:
                month = 12
                year -= 1

        # Reverse so oldest is first, current is last
        periods.reverse()
        return periods

    def _get_reporting_timezone(self) -> ZoneInfo | None:
        """Return the configured timezone as a ZoneInfo, or None."""
        if self.timezone:
            try:
                return ZoneInfo(self.timezone)
            except Exception:
                return None
        return None

    def process_offering(self) -> None:
        """Process all resources in this offering for usage reporting.

        Fetches all OK and ERRED resources for the offering and processes
        each one to collect and report usage data to Waldur. Includes
        error handling for individual resource failures. Then publishes the
        offering's software catalogue when it is configured and due.
        """
        logger.info(
            "Processing offering %s (%s)",
            self.offering.name,
            self.offering.uuid,
        )
        waldur_offering = marketplace_provider_offerings_retrieve.sync(
            client=self.waldur_rest_client,
            uuid=self.offering.api_uuid,
            field=[ProviderOfferingDetailsFieldEnum.COMPONENTS],
        )
        self._warn_without_api_key_daily_usage(waldur_offering)
        waldur_resources = marketplace_provider_resources_list.sync_all(
            client=self.waldur_rest_client,
            offering_uuid=[self.offering.api_uuid],
            state=[
                ResourceState.OK,
                ResourceState.ERRED,
            ],
            field=[
                ResourceFieldEnum.UUID,
                ResourceFieldEnum.BACKEND_ID,
                ResourceFieldEnum.NAME,
                ResourceFieldEnum.SLUG,
                ResourceFieldEnum.STATE,
                ResourceFieldEnum.PROJECT_UUID,
                ResourceFieldEnum.PROJECT_SLUG,
                ResourceFieldEnum.CUSTOMER_SLUG,
                ResourceFieldEnum.LIMITS,
                ResourceFieldEnum.BACKEND_METADATA,
                ResourceFieldEnum.ATTRIBUTES,
                ResourceFieldEnum.OFFERING_PLUGIN_OPTIONS,
                ResourceFieldEnum.OFFERING_BACKEND_ID,
                # A backend may scope what it reads to the resource's lifetime.
                ResourceFieldEnum.CREATED,
            ],
        )
        if not waldur_resources:
            logger.info("No resources to process")
        else:
            logger.info(
                "Fetched %s resources under %s offering", len(waldur_resources), self.offering.name
            )

        for index, waldur_resource in enumerate(waldur_resources or []):
            if index % _HEARTBEAT_BATCH_SIZE == 0:
                touch_heartbeat()
            try:
                self._process_resource_with_retries(waldur_resource, waldur_offering)
            except Exception as e:
                logger.exception(
                    "Error while processing allocation %s: %s",
                    waldur_resource.backend_id,
                    e,
                )

        # After this offering's usage, so a slow collection or import cannot hold it up.
        software_catalog.collect_and_publish(
            self.offering, self.resource_backend, self.waldur_rest_client
        )

    def _process_resource_with_retries(
        self,
        waldur_resource: WaldurResource,
        waldur_offering: ProviderOfferingDetails,
        retry_count: int = 10,
        delay: int = 5,
    ) -> None:
        for attempt_number in range(retry_count):
            try:
                logger.info(
                    "Attempt %s of %s, processing resource usage %s (%s)",
                    attempt_number + 1,
                    retry_count,
                    waldur_resource.name,
                    waldur_resource.backend_id,
                )
                self._process_resource(waldur_resource, waldur_offering)
                break
            except Exception as e:
                logger.warning(
                    "Error while processing resource %s (%s): %s",
                    waldur_resource.name,
                    waldur_resource.backend_id,
                    e,
                )
                logger.info(
                    "Retrying resource usage %s processing in %s seconds",
                    waldur_resource.backend_id,
                    delay,
                )
                if attempt_number == retry_count - 1:
                    # If last attempt failed, raise the exception
                    logger.warning(
                        "Failed to process resource usage %s after %s retries,"
                        "skipping to the next resource",
                        waldur_resource.backend_id,
                        retry_count,
                    )
                    raise
                # If not last attempt, wait and retry
                sleep(delay)

    def _check_usage_anomaly(
        self,
        component_type: str,
        current_usage: float,
        existing_usages: list[ComponentUsage] | None,
        summed_types: Collection[str] | None = None,
    ) -> bool:
        """Check if the current usage is lower than existing usage."""
        if self.resource_backend.supports_decreasing_usage:
            return False
        if not existing_usages:
            return False
        # Find all usage records for this component type
        component_usages = [usage for usage in existing_usages if usage.type_ == component_type]

        if not component_usages:
            return False

        summed = summed_types is None or component_type in summed_types
        if len(component_usages) > 1:
            # A plan switch inside the month leaves one row per plan; see
            # _month_figure for what the report must not fall below.
            logger.info(
                "Found %d usage records for component %s in the billing period; "
                "comparing against their %s",
                len(component_usages),
                component_type,
                "sum" if summed else "largest",
            )
        existing_usage = _month_figure(
            [float(present(u.usage, "component_usage.usage")) for u in component_usages], summed
        )
        if current_usage < existing_usage:
            logger.error(
                "Usage anomaly detected for component %s: "
                "Current usage %s is lower than existing usage %s",
                component_type,
                current_usage,
                existing_usage,
            )
            return True

        return False

    def _usage_rounding(self, component: str) -> str:
        """How ``component``'s usage is rounded for Waldur: its ``usage_rounding``."""
        return usage_rounding.component_rounding(
            getattr(self.resource_backend, "backend_components", None) or {}, component
        )

    def _submit_total_usage_for_resource(
        self,
        waldur_resource: WaldurResource,
        total_usage: dict[str, float],
        waldur_components: list[OfferingComponent],
        report_date: datetime.datetime | None = None,
        billing_period_start: datetime.date | None = None,
        daily_usage: dict[str, dict[str, float]] | None = None,
        descriptions: dict[str, str] | None = None,
        existing_usages: list[ComponentUsage] | None = None,
        must_write: Collection[str] = (),
        left_out: Collection[str] = (),
    ) -> list[str]:
        """Reports total usage for a backend resource to Waldur.

        Components whose usage would decrease are treated as anomalies.
        By default that blocks the whole payload. If the offering has
        ``omit_anomalous_usage_components`` enabled, only those components
        are omitted and the rest are still submitted. ``set_usage`` updates
        only the types in the request, so omitted components keep their
        existing values.

        Returns the omitted component types so the caller can skip the same
        types in per-user ``set_user_usages``. An empty list means nothing
        was refused (including the unchanged-totals early return).

        Args:
            waldur_resource: The Waldur resource to report usage for.
            total_usage: Dict of component_type -> usage amount.
            waldur_components: List of offering components from Waldur.
            report_date: Datetime to use as the report date. Defaults to current time.
            billing_period_start: Date of the billing period start. Defaults to
                first day of report_date's month.
            daily_usage: The period's usage per UTC day, ``{date: {component: usage}}``,
                when both the backend and Waldur take it per day. Usage-based components
                in it are then reported per day (``daily_usages``) instead of as a month
                total: Waldur derives their month from the days, and refuses a month total
                beside them. The comparisons above still use the month totals.
            descriptions: A description per component type, sent with its amount. The
                accrual checkpoint of an accrued component travels in it.
            existing_usages: The period's usage rows, when the caller has just read
                them; read here otherwise.
            must_write: Components to submit even when every amount is unchanged: an
                accrual checkpoint that has to move.
            left_out: Components deliberately absent from ``total_usage`` (an accrued
                one that is closed or was not measured); their rows do not count as
                a change.

        Returns:
            Component types omitted from ``set_usage`` because they decreased.
            Empty when nothing was omitted.

        Raises:
            UsageAnomalyError: When every offered component is anomalous
                and nothing remains to submit, or when the offering still
                uses drop-all anomaly behaviour.
        """
        # Waldur rejects usage amounts with more than 2 decimal places, so
        # round once here. Beyond satisfying the API, this keeps the
        # idempotency check and anomaly detection below in sync with what
        # Waldur actually stores: comparing a full-precision value against
        # the persisted 2-decimal record would never match and would force a
        # resubmission (and a downstream signal fan-out) on every cycle.
        # Each component is rounded the way its usage_rounding asks.
        total_usage = {
            component: usage_rounding.round_usage(amount, self._usage_rounding(component))
            for component, amount in total_usage.items()
        }

        logger.info("Setting usages for %s: %s", waldur_resource.backend_id, total_usage)
        resource_uuid = present(waldur_resource.uuid, "resource.uuid")

        component_types: list[str] = [
            component.type_ for component in waldur_components if component.type_
        ]
        missing_components = set(total_usage) - set(component_types)
        if missing_components:
            logger.warning(
                "The following components are not found in Waldur: %s",
                ", ".join(missing_components),
            )

        if report_date is None:
            report_date = backend_utils.get_current_time_in_timezone(self.timezone)
        if billing_period_start is None:
            billing_period_start = backend_utils.month_start(report_date).date()

        # Always fetch existing ComponentUsage records for this billing period.
        # Used for two purposes:
        #   1) idempotency check below (skip set_usage when nothing changed)
        #   2) anomaly detection on non-decreasing-usage backends
        if existing_usages is None:
            existing_usages = marketplace_component_usages_list.sync_all(
                client=self.waldur_rest_client,
                resource_uuid=resource_uuid,
                billing_period=billing_period_start,
                field=[
                    ComponentUsageFieldEnum.UUID,
                    ComponentUsageFieldEnum.TYPE,
                    ComponentUsageFieldEnum.USAGE,
                ],
            )

        # Idempotency: skip set_usage when the reported usage matches every
        # existing record. Avoids fanning out the marketplace post_save
        # signal chain (and downstream broker traffic) on cycles where the
        # backend reports no change. Particularly impactful for backends
        # that report on every cycle regardless of activity (e.g.
        # CSCS-DWDI reports zero usage for accounts with no jobs).
        # An accrued checkpoint that has to move is written whatever the amounts.
        descriptions = descriptions or {}
        summed = _summed_types(waldur_components)
        compared = [u for u in existing_usages if u.type_ not in left_out]
        if not must_write and self._usage_matches_existing(
            total_usage, compared, component_types, summed
        ):
            logger.info(
                "Usage unchanged for resource %s in billing period %s; "
                "skipping set_usage submission.",
                waldur_resource.backend_id,
                billing_period_start,
            )
            return []

        current_usage_by_type: dict[str, float] = {}
        for u in existing_usages:
            if isinstance(u.type_, Unset) or isinstance(u.usage, Unset):
                continue
            try:
                current_usage_by_type[u.type_] = float(u.usage)
            except (TypeError, ValueError):
                continue

        for component, new_amount in total_usage.items():
            current_amount = current_usage_by_type.get(component)
            if current_amount == new_amount:
                continue
            logger.debug(
                "Usage for resource %s, component %s: current=%s, new=%s, diff=%s",
                waldur_resource.backend_id,
                component,
                current_amount,
                new_amount,
                # A backend may hand back Decimal while current_amount comes back
                # from the API as float. Mixing the two raises, and a debug log must
                # never be the thing that fails a usage report.
                None if current_amount is None else round(float(new_amount) - current_amount, 2),
            )

        skipped_components: list[str] = []
        if not self.resource_backend.supports_decreasing_usage:
            # Filter out component usages that have per-user breakdowns;
            # only aggregate records should participate in anomaly detection.
            user_usages = marketplace_component_user_usages_list.sync_all(
                client=self.waldur_rest_client,
                resource_uuid=resource_uuid,
                component_usage_billing_period=billing_period_start,
                field=[ComponentUserUsageFieldEnum.COMPONENT_USAGE],
            )
            user_usage_parent_uuids = set()
            for uu in user_usages:
                if not isinstance(uu.component_usage, type(UNSET)) and uu.component_usage:
                    # component_usage is a URL like ".../marketplace-component-usages/{uuid}/"
                    parent_uuid = uu.component_usage.rstrip("/").split("/")[-1]
                    user_usage_parent_uuids.add(parent_uuid)

            aggregate_usages = (
                [u for u in existing_usages if str(u.uuid) not in user_usage_parent_uuids]
                if user_usage_parent_uuids
                else existing_usages
            )

            for component, amount in list(total_usage.items()):
                # An accrued component is Waldur's own figure plus an increment, so
                # it cannot fall, and after a plan switch it legitimately has one
                # row per plan, which the check would read as an anomaly.
                if (
                    component in component_types
                    and component not in descriptions
                    and self._check_usage_anomaly(component, amount, aggregate_usages, summed)
                ):
                    skipped_components.append(component)

            if skipped_components:
                logger.warning(
                    "Skipping usage update for components %s on resource %s "
                    "due to anomaly detection",
                    skipped_components,
                    waldur_resource.backend_id,
                )
                offering = getattr(self, "offering", None)
                if not getattr(offering, "omit_anomalous_usage_components", False):
                    raise UsageAnomalyError(
                        f"Usage anomaly detected for component {skipped_components[0]}"
                    )
                for component in skipped_components:
                    del total_usage[component]

                submittable = {c: a for c, a in total_usage.items() if c in component_types}
                if not submittable:
                    raise UsageAnomalyError(
                        f"Usage anomaly detected for component {skipped_components[0]}"
                    )

                # Remaining amounts may already match Waldur. Do not use
                # `_usage_matches_existing` here: that helper treats omitted
                # types as disappearances and would force a resubmit.
                if not must_write and self._reported_amounts_match_existing(
                    total_usage, existing_usages, component_types, summed
                ):
                    logger.info(
                        "Usage unchanged for resource %s in billing period %s "
                        "after omitting anomalous components %s; "
                        "skipping set_usage submission.",
                        waldur_resource.backend_id,
                        billing_period_start,
                        skipped_components,
                    )
                    return skipped_components

        # `recurring` is left at its default of False, which mastermind resolves
        # to a missing-usage policy of `none`: a period with no report stays
        # unreported. That is what auto-reporting wants — the agent re-reports
        # every component each cycle, so a silent period means the backend had
        # nothing to say about it, and neither repeating the last value nor
        # inventing a zero would be accurate. A later client release replaces
        # `recurring` with an explicit `missing_usage_policy` enum, where `none`
        # stays the intended value.
        by_day: set[str] = set()
        if daily_usage is not None:
            # Only usage-based components take days, and only those the days cover:
            # one the backend reported no days for keeps its month total.
            by_day = (
                spending_limits.usage_based_types(waldur_components)
                & set(total_usage)
                & {component for usages in daily_usage.values() for component in usages}
            )
        usage_objects = [
            ComponentUsageItemRequest(
                type_=component,
                amount=f"{amount:.2f}",
                description=descriptions.get(component, UNSET),
            )
            for component, amount in total_usage.items()
            if component in component_types and component not in by_day
        ]
        request_body = ComponentUsageCreateRequest(
            usages=usage_objects, resource=resource_uuid, date=report_date
        )
        if by_day and daily_usage is not None:
            days = spending_limits.fill_days(
                daily_usage,
                billing_period_start.year,
                billing_period_start.month,
                by_day,
                spending_limits.utc_today(),
            )
            # Sent as extra JSON, which a client that predates the field still writes.
            request_body.additional_properties["daily_usages"] = (
                spending_limits.daily_usage_items(
                    days, {component: self._usage_rounding(component) for component in by_day}
                )
            )
        marketplace_component_usages_set_usage.sync_detailed(
            client=self.waldur_rest_client, body=request_body
        )
        return skipped_components

    @staticmethod
    def _usage_matches_existing(
        total_usage: dict[str, float],
        existing_usages: list[ComponentUsage],
        component_types: list[str],
        summed_types: Collection[str] | None = None,
    ) -> bool:
        """Return True when the reported usage matches what Waldur already has.

        Compares the set of components and the per-component amount. If anything
        differs — new component appears, a component disappears, an amount
        changes — returns False so the caller proceeds with set_usage.
        """
        # Only components that exist in Waldur participate in the comparison;
        # the others are dropped at submission time anyway and logged above.
        new_pairs = {c: amount for c, amount in total_usage.items() if c in component_types}

        existing_by_type: dict[str, float] = {}
        for u in existing_usages:
            # SDK declares type_ and usage as Union[Unset, ...]; skip records
            # missing either field rather than treating them as a match.
            if isinstance(u.type_, Unset) or isinstance(u.usage, Unset):
                continue
            try:
                # One row per plan after a switch; see _month_figure.
                amount = float(u.usage)
            except (TypeError, ValueError):
                return False
            existing_by_type[u.type_] = _month_figure(
                [existing_by_type[u.type_], amount] if u.type_ in existing_by_type else [amount],
                summed_types is None or u.type_ in summed_types,
            )

        if set(new_pairs) != set(existing_by_type):
            return False

        # math.isclose with both rel_tol and abs_tol handles the
        # float / Decimal round-trip through the API (Waldur returns
        # amounts as Decimal-as-string) without false mismatches near
        # zero or for large magnitudes.
        return all(
            math.isclose(
                float(amount),
                existing_by_type[ctype],
                rel_tol=1e-9,
                abs_tol=1e-6,
            )
            for ctype, amount in new_pairs.items()
        )

    @staticmethod
    def _reported_amounts_match_existing(
        total_usage: dict[str, float],
        existing_usages: list[ComponentUsage],
        component_types: list[str],
        summed_types: Collection[str] | None = None,
    ) -> bool:
        """Return True when every component about to be submitted matches Waldur.

        Unlike ``_usage_matches_existing``, omitted types are ignored. Used
        after anomalous components have been dropped from the payload so a
        skipped type is not treated as a disappearance.
        """
        new_pairs = {c: amount for c, amount in total_usage.items() if c in component_types}
        if not new_pairs:
            return True

        existing_by_type: dict[str, float] = {}
        for u in existing_usages:
            if isinstance(u.type_, Unset) or isinstance(u.usage, Unset):
                continue
            try:
                # One row per plan after a switch; see _month_figure.
                amount = float(u.usage)
            except (TypeError, ValueError):
                return False
            existing_by_type[u.type_] = _month_figure(
                [existing_by_type[u.type_], amount] if u.type_ in existing_by_type else [amount],
                summed_types is None or u.type_ in summed_types,
            )

        for ctype, amount in new_pairs.items():
            if ctype not in existing_by_type:
                return False
            if not math.isclose(
                float(amount),
                existing_by_type[ctype],
                rel_tol=1e-9,
                abs_tol=1e-6,
            ):
                return False
        return True

    def _submit_bulk_user_usages_for_resource(
        self,
        usages: dict[str, dict[str, float]],
        waldur_component_usages: list[ComponentUsage] | None,
        report_date: datetime.datetime | None = None,
    ) -> None:
        """Reports per-user usage for all users in bulk, one API call per component.

        Args:
            usages: Mapping of username -> {component_type -> usage amount}.
            waldur_component_usages: List of component usage records from Waldur.
            report_date: Datetime to use as the report date. Defaults to current time.
        """
        if not waldur_component_usages:
            logger.warning("No component usages found, skipping per-user usage reporting")
            return

        if report_date is None:
            report_date = backend_utils.get_current_time_in_timezone(self.timezone)

        # Build offering user lookup: username -> offering user URL
        cached_offering_users = self._get_cached_offering_users()
        offering_user_urls: dict[str, str] = {
            ou.username: ou.url for ou in cached_offering_users if ou.username and ou.url
        }

        for component_usage in waldur_component_usages:
            component_type = component_usage.type_
            items: list[ComponentUserUsageCreateRequest] = []
            for username, user_usage in usages.items():
                usage = user_usage.get(component_type)
                if usage is None:
                    continue
                body = ComponentUserUsageCreateRequest(
                    username=username,
                    usage=f"{usage:.2f}",
                    date=report_date,
                )
                user_url = offering_user_urls.get(username)
                if user_url:
                    body.user = user_url
                items.append(body)

            if not items:
                continue

            logger.info(
                "Bulk submitting %d user usages for component %s",
                len(items),
                component_type,
            )
            marketplace_component_usages_set_user_usages.sync_detailed(
                uuid=present(component_usage.uuid, "component_usage.uuid"),
                client=self.waldur_rest_client,
                body=ComponentUserUsageBulkCreateRequest(usages=items),
            )

    def _process_resource(
        self,
        waldur_resource: WaldurResource,
        waldur_offering: ProviderOfferingDetails,
    ) -> None:
        """Processes usage report for the resource across configured billing periods."""
        resource_backend_id = present(waldur_resource.backend_id, "resource.backend_id")
        logger.info("Pulling resource %s (%s)", waldur_resource.name, resource_backend_id)

        # Record the month BEFORE pulling resource data so we can detect
        # a month-boundary crossing (e.g. pull at 23:59 Mar 31, process at 00:00 Apr 1).
        pre_pull_time = backend_utils.get_current_time_in_timezone(self.timezone)

        backend_resource_info = self.resource_backend.pull_resource(waldur_resource)
        if backend_resource_info is None:
            logger.warning("The resource %s is missing in backend", resource_backend_id)
            return

        resource_uuid = present(waldur_resource.uuid, "resource.uuid")

        # Invalidate cache of Waldur resource
        logger.info(
            "Fetching Waldur resource data for %s (%s)", waldur_resource.name, resource_backend_id
        )
        waldur_resource_info: WaldurResource = marketplace_provider_resources_retrieve.sync(
            client=self.waldur_rest_client,
            uuid=resource_uuid,
            field=[
                ResourceFieldEnum.UUID,
                ResourceFieldEnum.NAME,
                ResourceFieldEnum.BACKEND_ID,
                # Where accrual of a level starts for a resource never reported.
                ResourceFieldEnum.CREATED,
            ],
        )

        current_time = backend_utils.get_current_time_in_timezone(self.timezone)

        # If the month changed between pulling usage data and computing billing
        # periods, skip this resource.  The pre-fetched usage belongs to the old
        # month and would be incorrectly submitted into the new billing period.
        # The next reporting cycle (every 30 min) will handle it correctly.
        if (pre_pull_time.year, pre_pull_time.month) != (
            current_time.year,
            current_time.month,
        ):
            logger.warning(
                "Month boundary crossed while processing resource %s "
                "(data fetched for %04d-%02d, now %04d-%02d). "
                "Skipping to avoid misattributing usage across billing periods.",
                resource_backend_id,
                pre_pull_time.year,
                pre_pull_time.month,
                current_time.year,
                current_time.month,
            )
            return

        periods = self._compute_reporting_periods(current_time, self.reporting_periods)

        for year, month, is_current in periods:
            try:
                self._process_resource_period(
                    waldur_resource_info,
                    waldur_offering,
                    resource_backend_id,
                    backend_resource_info,
                    year,
                    month,
                    is_current,
                )
            except UnexpectedStatus as e:
                http_bad_request = 400
                if is_current or e.status_code != http_bad_request:
                    raise
                # A past-period 400 is expected when the backend refuses to
                # backfill usage-based components (their usage would create
                # retroactive invoice items) — that is benign, skip the period.
                # Reported per day, Waldur takes a past month's days from the
                # service provider while that month's invoice can still change, and
                # refuses them with the second message once it cannot.
                # Any other 400 (e.g. components not present on the offering)
                # is a real misconfiguration and must be surfaced, not masked.
                response_text = e.content.decode(errors="ignore")
                # The second is the same refusal for usage reported per day.
                if (
                    "backfilling past billing periods" in response_text
                    or "Usage of a past month can only be reported" in response_text
                ):
                    logger.info(
                        "Past period %04d-%02d skipped for resource %s: backend "
                        "does not allow backfilling usage-based components",
                        year,
                        month,
                        resource_backend_id,
                    )
                    # The same write would be refused on every pass; a backend that
                    # accrues levels skips that month from now on.
                    _settle_past_period(resource_uuid.hex, year, month)
                else:
                    logger.warning(
                        "Past period %04d-%02d rejected (HTTP 400) for resource %s: %s",
                        year,
                        month,
                        resource_backend_id,
                        response_text,
                    )
            except UsageAnomalyError:
                if is_current:
                    logger.info(
                        "Skipping per-user usage processing due to anomaly in usage reporting"
                    )
                    return
                logger.info(
                    "Skipping past period %04d-%02d for resource %s due to usage anomaly",
                    year,
                    month,
                    resource_backend_id,
                )
            except Exception:
                if is_current:
                    raise
                logger.warning(
                    "Failed to report past period %04d-%02d for resource %s, continuing",
                    year,
                    month,
                    resource_backend_id,
                    exc_info=True,
                )

        self._report_api_key_usages(waldur_resource, waldur_offering)

    def _warn_without_api_key_daily_usage(self, waldur_offering: ProviderOfferingDetails) -> None:
        """Say so when the backend reports per-key usage per day but the offering does not.

        Waldur offers day and week limits on an offering's API keys only where its
        ``api_key_daily_usage`` plugin option is on, since they are enforced against
        usage per key per day; without it a key gets month and total limits alone. Nothing about
        the report changes: this only tells the provider what turning it on would give.
        Skipped for a Waldur that takes no usage per day, which has no such option, and
        for an offering whose keys take no limits of their own (``api_key_limits`` off).
        """
        backend = self.resource_backend
        if getattr(backend, "supports_daily_usage", False) is not True:
            return
        if getattr(backend, "supports_resource_api_key_usage", False) is not True:
            return
        if not spending_limits.accepts_daily_usage(waldur_offering.components or None):
            return
        plugin_options = getattr(self.waldur_offering, "plugin_options", None)
        if spending_limits.generated_field(plugin_options, "api_key_limits") is False:
            return
        if spending_limits.generated_field(plugin_options, "api_key_daily_usage") is True:
            return
        logger.warning(
            "Offering %s does not declare api_key_daily_usage, so Waldur offers only "
            "month and total limits on its API keys; turn it on to offer day and week "
            "limits.",
            self.offering.uuid,
        )

    def _report_api_key_usages(
        self, waldur_resource: WaldurResource, waldur_offering: ProviderOfferingDetails
    ) -> None:
        """Report the usage per API key, where both sides support it.

        The current month's, and in the first ``api_key_final_report_days`` days of a
        month the previous month's final figures too.

        Waldur enforces a key's limits against this. Best-effort: the resource's own
        usage is already reported, and a failure here must not re-run it.
        """
        if not getattr(self.resource_backend, "supports_resource_api_key_usage", False):
            return
        if not resource_api_keys.manages_api_keys(waldur_resource):
            return
        component_types = [
            component.type_
            for component in waldur_offering.components or []
            if component.type_ and component.type_ in self.resource_backend.backend_components
        ]
        if not component_types:
            return
        try:
            resource_api_keys.report_api_key_usages(
                self.waldur_rest_client,
                self.resource_backend,
                present(waldur_resource.uuid, "resource.uuid").hex,
                present(waldur_resource.backend_id, "resource.backend_id"),
                component_types,
                final_report_days=getattr(
                    self, "api_key_final_report_days", resource_api_keys.FINAL_REPORT_DAYS
                ),
            )
        except Exception:
            logger.exception(
                "Failed to report per-key usage for resource %s", waldur_resource.backend_id
            )

    def _daily_usage(
        self,
        resource_backend_id: str,
        waldur_offering: ProviderOfferingDetails,
        year: int,
        month: int,
    ) -> dict[str, dict[str, float]] | None:
        """The period's usage per UTC day where the backend and Waldur both take it; else None.

        Day and week spending limits are checked against it. A Waldur without per-day
        usage keeps getting month totals, as before.
        """
        if getattr(self.resource_backend, "supports_daily_usage", False) is not True:
            return None
        if not spending_limits.accepts_daily_usage(waldur_offering.components or None):
            return None
        report = self.resource_backend.get_daily_usage_report_for_period(
            [resource_backend_id], year, month
        )
        return report.get(resource_backend_id, {})

    def _accrue_levels(
        self,
        waldur_resource_info: WaldurResource,
        backend_resource_info: BackendResourceInfo,
        total_usage: dict[str, float],
        accrued: dict[str, int],
        year: int,
        month: int,
        is_current: bool,
    ) -> _Accrued:
        """Turn the levels of accrued components into the period's totals.

        For the current month, each component's total grows by the level its
        checkpoint recorded times the time since that checkpoint. For a past month,
        the month is closed: if its checkpoint stops short of the month's end, the
        rest is accrued the same way. See ``BaseBackend.accrued_usage_components``
        and ``common/usage_accrual.py``.

        A component whose level the backend did not measure this pass is left out,
        so its total and checkpoint stay as they are and the next pass bills the gap.
        """
        tz = self._get_reporting_timezone() or datetime.timezone.utc
        period_start = datetime.datetime(year, month, 1, tzinfo=tz)
        next_year, next_month_index = divmod(year * 12 + month, 12)
        period_end = datetime.datetime(next_year, next_month_index + 1, 1, tzinfo=tz)
        measured = (backend_resource_info.usage or {}).get("TOTAL_ACCOUNT_USAGE") or {}
        levels = {c: measured[c] for c in accrued if measured.get(c) is not None}
        outcome = _Accrued(totals={c: v for c, v in total_usage.items() if c not in accrued})
        resource_uuid = present(waldur_resource_info.uuid, "resource.uuid")
        period_key = (resource_uuid.hex, year, month)
        if not is_current and period_key in _SETTLED_PAST_PERIODS:
            # Closed already, or refused by Waldur: nothing to read or write again.
            outcome.omitted = set(accrued)
            return outcome
        # Closing a past month bills its tail at its checkpoint's level, so it does
        # not need a measurement from this pass; the current month does.
        if is_current:
            outcome.omitted = set(accrued) - set(levels)
            if not levels:
                return outcome

        # Read with every field the submission needs too, so it need not read again.
        outcome.rows = marketplace_component_usages_list.sync_all(
            client=self.waldur_rest_client,
            resource_uuid=resource_uuid,
            billing_period=period_start.date(),
            field=[
                ComponentUsageFieldEnum.UUID,
                ComponentUsageFieldEnum.TYPE,
                ComponentUsageFieldEnum.USAGE,
                ComponentUsageFieldEnum.DESCRIPTION,
            ],
        )
        rows_by_type: dict[str, list[ComponentUsage]] = {}
        for row in outcome.rows:
            if isinstance(row.type_, str):
                rows_by_type.setdefault(row.type_, []).append(row)

        now = usage_accrual.utcnow()
        until = min(now, period_end) if is_current else period_end
        created = getattr(waldur_resource_info, "created", None)
        if isinstance(created, datetime.datetime):
            if created.tzinfo is None:
                created = created.replace(tzinfo=datetime.timezone.utc)
            fresh_start = max(period_start, created)
        else:
            fresh_start = period_start
        max_gap = self.resource_backend.max_accrual_gap_seconds
        # A quiet resource's checkpoint may lag the last pass by up to half the gap
        # (see the write rule below), so an outage is capped only after the full
        # gap on top of that lag.
        cap_from_checkpoint = max_gap + max_gap // 2
        # Read on the first component that needs it; None when it could not be read.
        opening_levels: dict | None = None
        opening_read = False
        # Past-month components whose tail this pass closes.
        closing: set = set()

        for component, unit_seconds in accrued.items():
            if is_current and component not in levels:
                continue
            rows = rows_by_type.get(component, [])
            amounts = [float(row.usage) for row in rows if not isinstance(row.usage, Unset)]
            stored = sum(amounts) if amounts else None
            checkpoint = usage_accrual.latest_checkpoint([row.description for row in rows])
            opening_level: float | None = None
            if is_current:
                # Without a checkpoint, a resource never reported starts where the
                # month (or the resource) does. A figure someone else reported is
                # kept as it stands, and accrual runs from this pass on.
                start = until if checkpoint is None and stored is not None else fresh_start
                if checkpoint is None and stored is None and fresh_start == period_start:
                    # The month's opening interval was held at the level the
                    # previous month last recorded, not at the one measured now.
                    if not opening_read:
                        opening_levels = self._previous_month_levels(
                            waldur_resource_info, period_start, accrued
                        )
                        opening_read = True
                    if opening_levels is None:
                        # The previous month could not be read: leave the component
                        # for the next pass rather than open the month at a guess.
                        outcome.omitted.add(component)
                        continue
                    opening_level = opening_levels.get(component)
            else:
                if checkpoint is None or checkpoint.at >= period_end:
                    outcome.omitted.add(component)
                    continue
                start = period_end
                closing.add(component)
            measured_now = levels.get(component)
            if not is_current and checkpoint is not None and checkpoint.level is not None:
                # Closing a past month: its tail was held at the level its checkpoint
                # recorded, and that is what the closing checkpoint records too, for
                # the next month to open at. The level measured now is after the
                # boundary.
                level = float(checkpoint.level)
            elif measured_now is not None:
                level = float(measured_now)
            else:
                outcome.omitted.add(component)
                continue
            accrual = usage_accrual.accrue(
                level=level,
                unit_seconds=unit_seconds,
                stored_total=stored,
                checkpoint=checkpoint,
                start_without_checkpoint=start,
                until=until,
                max_gap_seconds=cap_from_checkpoint,
                opening_level=opening_level,
                rounding=self._usage_rounding(component),
            )
            if accrual.capped_seconds:
                logger.warning(
                    "%s of %s was last accrued %.1f h before this pass; billing "
                    "only the last %.1f h",
                    component,
                    waldur_resource_info.backend_id,
                    (accrual.elapsed_seconds + accrual.capped_seconds) / 3600,
                    accrual.elapsed_seconds / 3600,
                )
            logger.info(
                "Accrued %s of %s for %04d-%02d over %.0f s, total %s; recorded level %s, "
                "measured this pass %s",
                component,
                waldur_resource_info.backend_id,
                year,
                month,
                accrual.elapsed_seconds,
                accrual.total,
                level,
                measured_now,
            )
            outcome.totals[component] = float(accrual.total)
            outcome.descriptions[component] = accrual.description
            # Writing can wait while nothing it would record has changed: the next
            # pass bills the longer interval at the same level. Not past half the gap
            # cap, which is meant for outages rather than for quiet resources.
            if (
                checkpoint is None
                or checkpoint.level is None
                or checkpoint.level != Decimal(str(level))
                or stored is None
                or usage_rounding.round_usage(accrual.total, self._usage_rounding(component))
                != round(stored, 2)
                or (until - checkpoint.at).total_seconds() >= max_gap / 2
            ):
                outcome.forced.add(component)
        if not is_current and not closing:
            # Every accrued component of that month is closed (or has nothing to
            # close): later passes need not read its rows again.
            _settle_past_period(*period_key)
        return outcome

    def _previous_month_levels(
        self,
        waldur_resource_info: WaldurResource,
        period_start: datetime.datetime,
        accrued: dict[str, int],
    ) -> dict[str, float] | None:
        """The level each accrued component last recorded in the month before.

        Read once per resource and month, on the month's first pass. The previous
        month's closing checkpoint records the level its tail was billed at, so the
        new month continues from it rather than from the level measured after the
        boundary.
        """
        previous = (period_start - datetime.timedelta(days=1)).date().replace(day=1)
        try:
            rows = marketplace_component_usages_list.sync_all(
                client=self.waldur_rest_client,
                resource_uuid=present(waldur_resource_info.uuid, "resource.uuid"),
                billing_period=previous,
                field=[ComponentUsageFieldEnum.TYPE, ComponentUsageFieldEnum.DESCRIPTION],
            )
        except Exception as e:
            # Not worth failing the whole pass for, nor worth guessing the opening
            # level permanently: the caller leaves the component for the next pass.
            logger.warning(
                "Could not read %s's previous month to open this one at its level; "
                "trying again next pass: %s",
                waldur_resource_info.backend_id,
                e,
            )
            return None
        levels: dict[str, float] = {}
        for component in accrued:
            checkpoint = usage_accrual.latest_checkpoint(
                [row.description for row in rows if row.type_ == component]
            )
            if checkpoint is not None and checkpoint.level is not None:
                levels[component] = float(checkpoint.level)
        return levels

    def _process_resource_period(
        self,
        waldur_resource_info: WaldurResource,
        waldur_offering: ProviderOfferingDetails,
        resource_backend_id: str,
        backend_resource_info: BackendResourceInfo,
        year: int,
        month: int,
        is_current: bool,
    ) -> None:
        """Process a single billing period for a resource."""
        billing_period_start = datetime.date(year, month, 1)
        # Build a report_date in the target period for the Waldur API,
        # preserving the same timezone as get_current_time_in_timezone uses.
        tz = self._get_reporting_timezone()
        report_date = datetime.datetime(year, month, 1, tzinfo=tz)
        accrued: dict[str, int] = getattr(
            self.resource_backend, "accrued_usage_components", dict
        )()
        if not isinstance(accrued, dict):
            # A backend that predates the hook, or a test double standing in for one.
            accrued = {}

        if is_current:
            # Use current-month data already fetched by pull_resource
            usages = dict(backend_resource_info.usage)
        else:
            logger.info(
                "Fetching historical usage for %s, period %04d-%02d",
                resource_backend_id,
                year,
                month,
            )
            period_report = self.resource_backend.get_usage_report_for_period(
                [resource_backend_id],
                year,
                month,
                waldur_resource=waldur_resource_info,
            )
            usages = dict(period_report.get(resource_backend_id, {}))
            # A backend that accrues levels may have a past month to close even when
            # it keeps no history of its own.
            if not usages and not accrued:
                logger.info(
                    "No historical data for %s in %04d-%02d, skipping",
                    resource_backend_id,
                    year,
                    month,
                )
                return

        total_usage = usages.pop("TOTAL_ACCOUNT_USAGE", None)
        accrual = _Accrued(totals={})
        if accrued:
            accrual = self._accrue_levels(
                waldur_resource_info,
                backend_resource_info,
                dict(total_usage or {}),
                accrued,
                year,
                month,
                is_current,
            )
            total_usage = accrual.totals
            # Per-user usage is reported as it comes, and a level is not a usage.
            usages = {
                user: {c: v for c, v in user_usage.items() if c not in accrued}
                for user, user_usage in usages.items()
            }
            if not total_usage:
                logger.info(
                    "Nothing to report for %s in %04d-%02d, skipping",
                    resource_backend_id,
                    year,
                    month,
                )
                return
        if total_usage is None:
            logger.warning(
                "No TOTAL_ACCOUNT_USAGE for %s in %04d-%02d, skipping",
                resource_backend_id,
                year,
                month,
            )
            return

        skipped_components = self._submit_total_usage_for_resource(
            waldur_resource_info,
            total_usage,
            present(waldur_offering.components, "offering.components"),
            report_date=report_date,
            billing_period_start=billing_period_start,
            daily_usage=self._daily_usage(resource_backend_id, waldur_offering, year, month),
            descriptions=accrual.descriptions,
            existing_usages=accrual.rows,
            must_write=accrual.forced,
            left_out=accrual.omitted,
        )

        # Skip per-user usage if the dict is empty
        if not usages:
            return

        # Skip per-user usage for components omitted from set_usage.
        for user_usage in usages.values():
            for component in skipped_components:
                user_usage.pop(component, None)

        waldur_component_usages = marketplace_component_usages_list.sync_all(
            client=self.waldur_rest_client,
            resource_uuid=present(waldur_resource_info.uuid, "resource.uuid"),
            billing_period=billing_period_start,
            field=[
                ComponentUsageFieldEnum.UUID,
                ComponentUsageFieldEnum.TYPE,
                ComponentUsageFieldEnum.USAGE,
            ],
        )
        logger.info("Setting per-user usages for period %04d-%02d", year, month)
        self._submit_bulk_user_usages_for_resource(
            usages, waldur_component_usages, report_date=report_date
        )


class OfferingImportableResourcesProcessor(OfferingBaseProcessor):
    """Processes importable resources for the offering and reports them to Waldur."""

    BACKEND_TYPE_KEY = "order_processing_backend"

    def process_offering(self) -> None:
        """This function is blank because the processor operates over backend resource request."""

    def _find_project_uuid(self, local_resource_info: BackendResourceInfo) -> UUID | None:
        """Return the Waldur project of a backend resource, or None if it has none."""
        if local_resource_info.project_uuid is not None:
            # Not looked up: the project listings hide projects the agent has no role in.
            return local_resource_info.project_uuid

        project_prefix = self.offering.backend_settings.get("project_prefix") or ""
        parent_id = local_resource_info.parent_id or ""
        if parent_id.strip() and not parent_id.startswith(project_prefix):
            logger.info(
                "The parent_id %s of the resource %s does not have a required prefix, skipping it",
                parent_id,
                local_resource_info.backend_id,
            )
            return None

        project_slug = parent_id.removeprefix(project_prefix)
        if not project_slug.strip():
            # Waldur's CharFilter strips whitespace and ignores an empty slug,
            # listing every project the agent can see.
            logger.warning(
                "The backend reports no parent project for the resource %s, skipping it",
                local_resource_info.backend_id,
            )
            return None

        waldur_projects = projects_list.sync(
            slug=project_slug,
            client=self.waldur_rest_client,
            field=[ProjectFieldEnum.UUID, ProjectFieldEnum.SLUG],
        )
        if not waldur_projects:
            logger.info(
                "No Waldur project found for slug %s, skipping resource %s import",
                project_slug,
                local_resource_info.backend_id,
            )
            return None
        if len(waldur_projects) != 1 or waldur_projects[0].slug != project_slug:
            logger.warning(
                "Expected a single Waldur project matching slug %s, got %d; "
                "skipping resource %s import",
                project_slug,
                len(waldur_projects),
                local_resource_info.backend_id,
            )
            return None
        return present(waldur_projects[0].uuid, "project.uuid")

    def _process_importable_resource(self, local_resource_info: BackendResourceInfo) -> bool:
        logger.info("Processing importable resource %s", local_resource_info.backend_id)
        project_uuid = self._find_project_uuid(local_resource_info)
        if project_uuid is None:
            return False

        existing_backend_resources = backend_resources_list.sync_all(
            backend_id=local_resource_info.backend_id,
            project_uuid=project_uuid,
            offering_uuid=self.offering.api_uuid,
            client=self.waldur_rest_client,
        )

        if existing_backend_resources:
            logger.info(
                "Backend resource with id %s already exists in Waldur project %s, "
                "skipping submission",
                local_resource_info.backend_id,
                project_uuid.hex,
            )
            return False

        logger.info(
            "Submitting backend resource %s to Waldur project %s",
            local_resource_info.backend_id,
            project_uuid.hex,
        )
        limits = self.resource_backend.get_resource_limits(local_resource_info.backend_id)
        backend_metadata = {
            "limits": limits,
        }
        payload = BackendResourceRequest(
            name=local_resource_info.backend_id,
            project=project_uuid,
            offering=self.offering.api_uuid,
            backend_id=local_resource_info.backend_id,
            backend_metadata=BackendResourceRequestBackendMetadata.from_dict(backend_metadata),
        )
        backend_resources_create.sync(
            body=payload,
            client=self.waldur_rest_client,
        )
        return True

    def _pre_process_backend_resource_request(self, request_uuid: str) -> None:
        backend_resource_request = backend_resource_requests_retrieve.sync(
            uuid=request_uuid,
            client=self.waldur_rest_client,
        )
        backend_resource_requests_start_processing.sync(
            uuid=backend_resource_request.uuid,
            client=self.waldur_rest_client,
        )

    def _get_waldur_resources(self) -> dict[str, WaldurResource]:
        waldur_resources = marketplace_provider_resources_list.sync_all(
            offering_uuid=[self.offering.uuid],
            # Every state but Terminated: Waldur still manages these.
            state=[
                ResourceState.CREATING,
                ResourceState.OK,
                ResourceState.ERRED,
                ResourceState.UPDATING,
                ResourceState.TERMINATING,
            ],
            client=self.waldur_rest_client,
        )

        waldur_resources_filtered = {
            resource.backend_id: resource for resource in waldur_resources if resource.backend_id
        }

        logger.info(
            "Fetched %s resources (%s with backend_id set) under %s offering",
            len(waldur_resources),
            len(waldur_resources_filtered),
            self.offering.name,
        )
        return waldur_resources_filtered

    def process_request(self, request_uuid: str) -> None:
        """Process backend resource request.

        List all resource in the backend, compare their backend_ids with ones from Waldur
        and report only ones absent in Waldur.
        """
        try:
            logger.info(
                "Processing backend resource request %s for offering %s",
                request_uuid,
                self.offering.name,
            )

            self._pre_process_backend_resource_request(request_uuid)
            waldur_resources: dict[str, WaldurResource] = self._get_waldur_resources()

            local_resource_list = self.resource_backend.list_resources()
            local_resources = {resource.backend_id: resource for resource in local_resource_list}

            importable_resource_backend_ids = local_resources.keys() - waldur_resources.keys()
            logger.info(
                "Found %d backend resources absent in Waldur",
                len(importable_resource_backend_ids),
            )

            offered_count = 0
            skipped_count = 0
            failed_count = 0
            for backend_id in importable_resource_backend_ids:
                try:
                    local_resource = local_resources[backend_id]
                    if self._process_importable_resource(local_resource):
                        offered_count += 1
                    else:
                        skipped_count += 1
                except Exception as e:
                    failed_count += 1
                    logger.error(
                        "Unable to process importable resource %s reason: %s", backend_id, e
                    )

            if importable_resource_backend_ids and offered_count == 0 and skipped_count > 0:
                logger.warning(
                    "Skipped all %d backend resources for offering %s (offered=%d, skipped=%d, "
                    "failed=%d)",
                    len(importable_resource_backend_ids),
                    self.offering.name,
                    offered_count,
                    skipped_count,
                    failed_count,
                )
            else:
                logger.info(
                    "Processed %d backend resources for offering %s (offered=%d, skipped=%d, "
                    "failed=%d)",
                    len(importable_resource_backend_ids),
                    self.offering.name,
                    offered_count,
                    skipped_count,
                    failed_count,
                )

            logger.info("Setting backend resource request %s as done", request_uuid)
            backend_resource_requests_set_done.sync(
                uuid=request_uuid,
                client=self.waldur_rest_client,
            )
        except Exception as e:
            logger.info("Unable to process importable resources reason: %s", e)
            error_message, error_traceback = utils.format_waldur_error_details(
                e, self.expose_backend_error_details
            )
            payload = BackendResourceRequestSetErredRequest(
                error_message=error_message,
                error_traceback=error_traceback,
            )
            backend_resource_requests_set_erred.sync(
                uuid=request_uuid,
                client=self.waldur_rest_client,
                body=payload,
            )


def _as_dict(value: object) -> dict:
    """A generated-client mapping (an attrs class) or a dict as a dict; {} for none."""
    if value is None or isinstance(value, Unset):
        return {}
    to_dict = getattr(value, "to_dict", None)
    raw = to_dict() if callable(to_dict) else value
    return raw if isinstance(raw, dict) else {}


def _order_new_options(order: OrderDetails) -> dict:
    """The options an UPDATE order sets, or {} for an order that sets none.

    Waldur puts them under ``new_options`` in the order's attributes.
    """
    new_options = _as_dict(getattr(order, "attributes", None)).get("new_options")
    return new_options if isinstance(new_options, dict) else {}


def _resource_release(waldur_resource: WaldurResource) -> str:
    """The release the resource runs, or is to be created on; "" for none."""
    release = _as_dict(getattr(waldur_resource, "options", None)).get(RELEASE_OPTION)
    return release if isinstance(release, str) else ""
