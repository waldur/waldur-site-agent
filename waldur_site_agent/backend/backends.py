"""Generic backend classes."""

from __future__ import annotations

import threading
from abc import ABC, abstractmethod
from collections.abc import Iterable, Mapping
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING, ClassVar, cast

from waldur_api_client.client import AuthenticatedClient
from waldur_api_client.models.offering_user import OfferingUser
from waldur_api_client.models.offering_user_state import OfferingUserState
from waldur_api_client.models.order_details import OrderDetails
from waldur_api_client.models.project import Project
from waldur_api_client.models.resource import Resource as WaldurResource
from waldur_api_client.models.resource_state import ResourceState

from waldur_site_agent.backend import logger, quota, software_catalog, structures, utils

if TYPE_CHECKING:
    from waldur_site_agent.common.structures import Offering
from waldur_site_agent.backend.clients import BaseClient, UnknownClient
from waldur_site_agent.backend.exceptions import (
    BackendError,
    BackendNotReadyError,
    DuplicateResourceError,
    UserNotProvisionedError,
)
from waldur_site_agent.common.limit_precision import fit_limit

UNKNOWN_BACKEND_TYPE = "unknown"

# Per-thread state for the pull in progress. pull_resources sets include_usage
# here for the duration of one call and the default _pull_backend_resource reads
# it, so the flag never has to travel through pull_resource /
# _pull_backend_resource -- whose many plugin overrides keep their signatures.
# Thread-local rather than instance state: a STOMP subscription runs on its own
# thread and a thread is synchronous through one pull, so a backend instance
# reached from two threads can never see the other's flag.
_PULL_STATE = threading.local()

# One lock per backend resource name, shared by every backend of the process.
# Event mode handles each offering's orders on a thread of its own, and two
# offerings of one cluster can derive the same name for one project's
# allocations: without the lock both can find the name free and both create it.
_CREATE_LOCKS: dict[str, threading.Lock] = {}
_CREATE_LOCKS_GUARD = threading.Lock()


def _create_lock(resource_backend_id: str) -> threading.Lock:
    """The lock that serialises the creation of resources with this name."""
    with _CREATE_LOCKS_GUARD:
        return _CREATE_LOCKS.setdefault(resource_backend_id, threading.Lock())


def _pull_include_usage() -> bool:
    """Whether the pull running on this thread wants the usage report (True outside one)."""
    return bool(getattr(_PULL_STATE, "include_usage", True))


def _pull_strict() -> bool:
    """Whether the pull running on this thread must fail loudly (False outside one)."""
    return bool(getattr(_PULL_STATE, "strict", False))


class AddedUsers(set):
    """Users added to a resource, plus those the backend failed to add.

    A plain set to every caller that only wants the added names; membership
    sync also reads ``failed`` ({username: cause}) to log the users it could
    not add. Set operations and copies return a plain ``set`` and
    drop ``failed``, so read it from the object the backend returned.
    """

    def __init__(
        self, added: Iterable[str] = (), failed: Mapping[str, str] | None = None
    ) -> None:
        """Hold the added usernames and the cause for each failed one."""
        super().__init__(added)
        self.failed: dict[str, str] = dict(sorted((failed or {}).items()))


class RemovedUsers(list):
    """Users no longer associated with a resource, plus those that failed to go.

    A plain list to every caller that only wants the removed names (see
    ``remove_users_from_resource``); ``failed`` maps each removal the backend
    attempted and could not complete to its cause. Slicing, concatenation and
    copies return a plain ``list`` and drop ``failed``.
    """

    def __init__(
        self, removed: Iterable[str] = (), failed: Mapping[str, str] | None = None
    ) -> None:
        """Hold the removed usernames and the cause for each failed one."""
        super().__init__(removed)
        self.failed: dict[str, str] = dict(sorted((failed or {}).items()))


class PendingOrderDecision(Enum):
    """Decision for an order in PENDING_PROVIDER state."""

    ACCEPT = "accept"
    REJECT = "reject"
    PENDING = "pending"


class BackendRole(str, Enum):
    """A role an offering can assign to a backend, named after its config key without ``_backend``.

    Username management is not listed: those backends come from their own entry point
    group, so the group already says which role they fill.
    """

    ORDER_PROCESSING = "order_processing"
    MEMBERSHIP_SYNC = "membership_sync"
    REPORTING = "reporting"


class BaseBackend(ABC):
    """Backend class with implemented generic methods and other abstract methods."""

    # Roles an offering may assign to this backend. Published in the plugin catalogue
    # so Waldur can offer only fitting backends per role; a backend that only reports
    # usage narrows it to REPORTING.
    supported_roles: ClassVar[tuple[BackendRole, ...]] = (
        BackendRole.ORDER_PROCESSING,
        BackendRole.MEMBERSHIP_SYNC,
        BackendRole.REPORTING,
    )

    # Capability flag: Set to True for backends where usage can decrease
    # (e.g., storage backends reporting current state, not accumulated usage)
    supports_decreasing_usage: bool = False

    # Capability flag: Set to True for backends that use async order tracking
    # via order.backend_id (e.g., Waldur-to-Waldur federation).
    # When enabled, the processor checks order.backend_id on EXECUTING orders
    # and calls check_pending_order() to track remote order completion.
    supports_async_orders: bool = False

    # Opt-in, for async backends: when check_pending_order() fails an order, the
    # processor rewrites the order's backend_id to this prefix + the old value before
    # erring it. Waldur's Retry keeps backend_id, so without the marker a retried order
    # would poll the same failed operation and err again; with it, the processor treats
    # the order as not yet submitted and runs it anew. None keeps backend_id as it is.
    failed_pending_order_prefix: str | None = None

    # Whether the backend puts a resource on a release of its offering and moves it
    # to another. Waldur holds a resource's release as the reserved option
    # "release_version" in the resource's options: the ordered release from the
    # moment a create order is placed, so the create and restore paths read it from
    # waldur_resource.options (a restore order's attributes keep the release the
    # resource was created with). A release change is an update order whose
    # new_options hold only {"release_version": <target>}. A backend that sets this
    # acts on that key in update_resource_options (or in update_resource, with
    # handles_update_orders) and raises when the move fails. Set it on the class:
    # the agent reads it without building the backend.
    # The agent reports the capability to Waldur only when the offering also sets
    # release_changes_enabled, and errs a release change it cannot carry out
    # instead of completing it.
    supports_release_changes: bool = False

    # Whether the backend manages resource API keys. The agent — not Waldur — mints
    # them: it applies a key to the backend first and only then reports the value, so
    # a key Waldur stores is always one the backend already accepts.
    #
    # An implementation provides two methods. Generation takes the resource backend id
    # and a count, and returns one dict per key with the public "client_id" and the
    # secret "api_key"; it runs once, at provisioning. Rotation takes the client_id
    # being rotated, the resource backend id, and the client_ids Waldur currently
    # holds for that resource. It returns just the new secret when the client_id is a
    # stable slot, or both halves when the public identifier rotates with it (an S3
    # access key). The known set lets a backend drop keys Waldur never learned about,
    # such as the residue of a rotation whose reply was lost; None means unknown, so
    # nothing is pruned — reading it as empty would delete every live credential.
    #
    # Those two methods are the whole contract unless the backend also sets
    # supports_resource_api_key_lifecycle.
    supports_resource_api_keys: bool = False

    # Whether the backend governs its keys one by one, beyond generation and
    # rotation: mint a single key on demand, pause and resume one key, delete one
    # key, and apply one key's limits and model allowlist. Each is a command from
    # Waldur that the agent carries out on the backend first and acknowledges to
    # Waldur second, as with rotation. Only meaningful with
    # supports_resource_api_keys, and gated separately because not every backend
    # with keys can honour it: ceph-s3's access key rotates with its secret and
    # pausing it is a no-op, so it keeps the two-method contract.
    #
    # A per-key pause is a separate verb from pause_resource, not a variant of it:
    # a key can be paused while its resource is serving, and restoring the resource
    # must leave that key paused. See the *_resource_key methods below.
    supports_resource_api_key_lifecycle: bool = False

    # Whether this (reporting) backend can attribute usage to individual API keys,
    # through get_resource_key_usage_report. Waldur holds a key's limits and pauses it
    # once its reported usage reaches one, so this is what makes per-key limits work
    # on a backend that has no budget primitive of its own.
    supports_resource_api_key_usage: bool = False

    # Whether this (reporting) backend can report usage per UTC day, through
    # get_daily_usage_report_for_period and, with supports_resource_api_key_usage,
    # get_resource_key_daily_usage_report. A Waldur with per-day usage needs it for day
    # and week spending limits; to a Waldur without it the agent sends month totals.
    supports_daily_usage: bool = False

    # Whether the backend takes a key's limits per period. Its mint_resource_key,
    # resume_resource_key, update_resource_key and rotate_resource_key are then also
    # handed ``spending_limits``: ``{component: {period: amount}}`` from a Waldur with
    # per-period key limits, or None from one without, beside the month-only
    # ``limits`` every Waldur sends.
    supports_spending_limit_periods: bool = False

    # Whether the backend's mint_resource_key, pause_resource, downscale_resource,
    # restore_resource and set_resource_limits also take ``resource_uuid``, the Waldur
    # resource the call is for. A backend whose names are chosen by whoever orders the
    # resource records it on what it creates, to tell its own from others in the same
    # namespace; the backend id alone cannot.
    takes_resource_uuid: bool = False

    # Whether a new resource's backend id must be unique in Waldur's history for the
    # offering. The order processor then checks it as if the offering had set
    # ``check_backend_id_uniqueness``, for a backend whose resources would otherwise
    # share state on the backend under one id.
    requires_unique_backend_id: bool = False

    # Whether the backend wants the Waldur client of the processor that drives it, for
    # calls that carry the resource but not a client (``pull_resource``,
    # ``delete_resource``) and need to read what Waldur holds for it. The processor
    # hands it over once, through ``bind_waldur_client``.
    wants_waldur_client: bool = False
    waldur_rest_client: AuthenticatedClient | None = None

    # The longest interval one reporting pass may bill for a component listed by
    # accrued_usage_components. A longer gap, such as an agent outage, is billed only
    # this far: the level measured at its end may have been reached just before.
    # A day, as Waldur caps its own OpenStack accumulation.
    max_accrual_gap_seconds: int = 86400

    # Capability flag: Set to True for backends that depend on a remote API during
    # order processing. The processor calls run_preflight() once per offering
    # cycle before handling orders.
    supports_cycle_preflight: bool = False

    # Capability flag: Set to True for backends that can create POSIX home
    # directories for their users. Gates the standalone homedir-creation command
    # (``create_homedirs_for_offering_users``) so it is driven by what a backend
    # declares rather than by its backend type. The default implementation of
    # ``create_user_homedirs`` shells out to the local ``mkhomedir_helper``, which
    # is meaningless for API-only backends — hence opt-in.
    supports_user_homedirs: bool = False

    # Capability flag: Set to True for backends that implement
    # ``apply_periodic_settings`` (periodic usage-policy limits pushed by Waldur).
    # The default implementation returns an explicit failure result so the caller
    # always has something to report back to Waldur.
    supports_periodic_settings: bool = False

    # Capability flag: Set to True for backends that mirror project metadata and
    # need the full source project. When enabled, the processor pre-fetches the
    # source project from Waldur and passes it to sync_resource_project so the
    # plugin never calls Waldur itself.
    requires_source_project: bool = False

    # Capability flag: Set to True for backends that need to know who each of a
    # resource's API keys is assigned to (a chat surface that follows the person's
    # key, for instance). When enabled, and the offering manages its keys one by one,
    # the processor joins Waldur's key listing to the offering users and passes the
    # result to sync_resource_key_assignees, so the plugin never calls Waldur itself.
    requires_resource_key_assignees: bool = False

    # Capability flag: Set to True for backends that create a person's account at
    # the backend with a password of their own (a chat account, for instance). When
    # enabled, every membership sync of a resource asks ``initial_password`` for each
    # member whose offering user carries none yet and stores the answer in Waldur,
    # where only that person can reveal it. See ``common.initial_passwords``.
    issues_initial_passwords: bool = False

    # Capability flag: Set to True for backends where every resource federated from a
    # given source project collapses onto one shared backend project (e.g. Waldur-to-
    # Waldur federation). When enabled, membership sync reconciles against the union of
    # consented teams across all the project's resources, so a user is kept while they
    # consent to any offering with a resource in the project instead of being revoked
    # when a sibling offering's team is synced.
    shared_project_membership: bool = False

    # How many times to attempt fetching the team for a resource before giving
    # up.  The retry loop only fires when the team list comes back empty, so it
    # covers the race where Waldur hasn't yet committed a new membership row.
    # Set > 1 in backends where that race is common (e.g. Nextcloud via STOMP).
    # Applied in both order-processing and HTTP-polling paths.
    team_fetch_attempts: int = 1

    # Seconds to wait between team-fetch retries.  Paired with team_fetch_attempts.
    team_fetch_delay: float = 3.0

    # Resource states the membership processor should fetch and handle.
    # Override in subclasses that need to process resources in additional
    # states (e.g., CREATING for backends with async order tracking).
    handled_resource_states: ClassVar[list] = [ResourceState.OK, ResourceState.ERRED]

    def __init__(self, backend_settings: dict, backend_components: dict[str, dict]) -> None:
        """Init backend info."""
        self.backend_type = "abstract"
        self.backend_settings = backend_settings
        self.backend_components = backend_components
        self.client: BaseClient = UnknownClient()
        self.service_provider_uuid: str | None = None
        self.timezone: str = ""
        # The Waldur API client of the processor running this backend; set by the
        # processor, None when the backend is used on its own (CLI tools, tests).
        self.waldur_rest_client: AuthenticatedClient | None = None
        # True while the backend serves ``waldur_site_load_historical_usage``. The
        # loader reads an empty ``get_usage_report_for_period`` as "no usage" and, with
        # ``--reconcile-stale``, zeroes the period, so a backend that quietly skips a
        # period in the reporting cycle should raise for the loader instead.
        self.historical_load: bool = False
        # Partition names from the offering; populated by the processor when
        # the offering carries OfferingPartition records (SLURM-specific use).
        self.offering_partitions: list[str] = []
        # Whether the backend threads offering partitions into associations
        # (SLURM ``enforce_offering_partitions``). Used by the processor to emit
        # a pointed warning when partition enforcement cannot take effect because
        # the offering is not configured to produce usernames.
        self.partition_enforcement_enabled: bool = False

    def remote_waldur_base_urls(self) -> list[str]:
        """Base URLs of any remote Waldur this backend calls with the Waldur API client.

        The processor treats a 4xx from its own Waldur as a bookkeeping problem
        rather than a backend failure. A Waldur-to-Waldur backend returns its
        target here so the target's errors stay backend errors even when it
        shares the agent's origin (served under a path, or on loopback).
        """
        return []

    @abstractmethod
    def ping(self, raise_exception: bool = False) -> bool:
        """Check if the backend system is reachable and operational.

        Called by diagnostics and health checks before any agent mode starts processing.
        Implementations should attempt a lightweight connection to the backend system
        (e.g., listing resources or running a version command).

        Args:
            raise_exception: If True, raise BackendError on failure instead of returning False.

        Returns:
            True if the backend is reachable, False otherwise.

        No-op guidance:
            Return False if your backend has no health check mechanism.
        """

    def run_preflight(self) -> None:
        """Verify the backend is reachable before a processing cycle.

        Called by the order processor when supports_cycle_preflight is True.
        Override to probe specific API endpoints.

        Raises:
            BackendNotReadyError: If ping() returns False.
        """
        if self.ping():
            return
        msg = f"Backend {self.backend_type} not reachable (ping failed)"
        logger.warning(msg)
        raise BackendNotReadyError(msg)

    @abstractmethod
    def diagnostics(self) -> bool:
        """Log diagnostic information about the backend and return status.

        Called by the ``waldur_site_diagnostics`` CLI tool. Implementations should
        log useful debugging information (version, connectivity, configuration)
        and return whether the backend is healthy.

        Returns:
            True if diagnostics pass, False if issues are detected.

        No-op guidance:
            Log a message indicating diagnostics are not supported and return True.
        """

    @abstractmethod
    def list_components(self) -> list[str]:
        """Return a list of computing component types available on the backend.

        Called during diagnostics to verify that the backend exposes the same
        components that are configured in ``backend_components``.

        Returns:
            List of component type identifiers (e.g., ``["cpu", "mem", "gres/gpu"]``
            for SLURM, or ``["deposit"]`` for MOAB).

        No-op guidance:
            Return an empty list if component discovery is not supported.
        """

    @abstractmethod
    def _get_usage_report(self, resource_backend_ids: list[str]) -> dict:
        """Collect usage report for the specified resources.

        Called by the ``report`` agent mode (via ``pull_resource``) and
        ``membership_sync`` mode. Must return a nested dict keyed by resource
        backend ID, containing per-user usage and a ``TOTAL_ACCOUNT_USAGE`` entry.

        Args:
            resource_backend_ids: List of backend resource identifiers to report on.

        Returns:
            Nested dict with the following structure::

                {
                    "<resource_backend_id>": {
                        "TOTAL_ACCOUNT_USAGE": {"cpu": 1000, "mem": 2048},
                        "user1": {"cpu": 500, "mem": 1024},
                        "user2": {"cpu": 500, "mem": 1024},
                    }
                }

            Component keys must match those defined in ``backend_components``.
            Values are in **Waldur units** (after applying ``unit_factor`` conversion).
            The ``TOTAL_ACCOUNT_USAGE`` key is required and should be the sum of all
            per-user usages.

        No-op guidance:
            Return an empty dict ``{}`` if usage reporting is not supported.
        """

    def get_usage_report_for_period(
        self,
        resource_backend_ids: list[str],  # noqa: ARG002
        year: int,  # noqa: ARG002
        month: int,  # noqa: ARG002
        waldur_resource: WaldurResource | None = None,  # noqa: ARG002
    ) -> dict:
        """Collect usage report for a specific historical billing period.

        Override this method to enable multi-period usage reporting. By default,
        returns an empty dict, meaning the backend does not support historical
        usage queries. The processor will skip past periods for such backends.

        Args:
            resource_backend_ids: List of backend resource identifiers to report on.
            year: Year of the billing period (e.g., 2024).
            month: Month of the billing period (1-12).
            waldur_resource: Optional Waldur resource object, can be used by backends
                to extract context such as cluster filtering from offering_backend_id.

        Returns:
            Same structure as ``_get_usage_report``: nested dict keyed by
            resource backend ID with per-user and TOTAL_ACCOUNT_USAGE entries.
            Return ``{}`` if historical reporting is not supported.
        """
        return {}

    def get_software_catalog(self) -> software_catalog.SoftwareCatalogReport | None:
        """Collect the software this backend offers.

        Called by ``report`` mode once per ``software_catalog.interval_hours``,
        and only when ``backend_settings`` has a ``software_catalog`` section.
        Override it to publish the cluster's catalogue, built with
        ``software_catalog.SoftwareCatalogBuilder``, and to report which versions
        of linked shared catalogues are installed.

        Returns:
            The report, or None when the backend does not collect software.
        """
        return None

    def accrued_usage_components(self) -> dict[str, int]:
        """Components this backend reports as a level rather than as a period total.

        A level is what the resource holds at the moment of the pass, such as stored
        gigabytes, from a backend that keeps no history to integrate. For these
        components the current-period ``TOTAL_ACCOUNT_USAGE`` carries the level, and
        the reporting processor turns it into the period's total: each pass adds the
        level times the time since the previous pass, as Waldur accrues OpenStack
        usage, and keeps the checkpoint in the usage row's description (see
        ``common/usage_accrual.py``). The first pass of a month closes the previous
        month at the level then measured. Per-user usage is not accrued, so per-user
        entries for these components are not reported.

        Returns:
            ``{component_type: seconds in one billed unit of time}``, such as 86400
            for a component billed in GB-days. Empty by default: every component is
            reported as the period's total.
        """
        return {}

    def get_daily_usage_report_for_period(
        self,
        resource_backend_ids: list[str],
        year: int,
        month: int,
    ) -> dict[str, dict[str, dict[str, float]]]:
        """Collect a month's usage per UTC day (``supports_daily_usage``).

        Returns ``{resource_backend_id: {"YYYY-MM-DD": {component: usage}}}`` in
        Waldur units. A day with no usage may be left out; the agent reports it as
        zero. Summed over the days, the figures equal the month's
        ``TOTAL_ACCOUNT_USAGE``. Only components Waldur bills by usage are reported
        per day; the others keep their month total.
        """
        del resource_backend_ids, year, month
        return {}

    @abstractmethod
    def downscale_resource(self, resource_backend_id: str) -> bool:
        """Downscale the resource, restricting its capabilities.

        Called by ``membership_sync`` mode when a Waldur resource enters
        a downscaled state (e.g., allocation nearing exhaustion). The exact
        behavior is backend-specific (e.g., SLURM sets a restrictive QoS).

        Args:
            resource_backend_id: Backend identifier for the resource.

        Returns:
            True if downscaling succeeded, False otherwise.

        No-op guidance:
            Return True if your backend has no concept of resource downscaling.
        """

    @abstractmethod
    def pause_resource(self, resource_backend_id: str) -> bool:
        """Pause the resource, preventing all usage.

        Called by ``membership_sync`` mode when a Waldur resource is paused
        (e.g., allocation fully exhausted or administratively suspended).

        Args:
            resource_backend_id: Backend identifier for the resource.

        Returns:
            True if pausing succeeded, False otherwise.

        No-op guidance:
            Return True if your backend has no concept of resource pausing.
        """

    @abstractmethod
    def restore_resource(self, resource_backend_id: str) -> bool:
        """Restore the resource to normal operation after downscaling or pausing.

        Called by ``membership_sync`` mode when a Waldur resource returns to
        normal state (e.g., allocation topped up or administrative hold lifted).

        Args:
            resource_backend_id: Backend identifier for the resource.

        Returns:
            True if restoration succeeded, False otherwise.

        No-op guidance:
            Return True if your backend has no concept of resource pausing/downscaling.
        """

    @abstractmethod
    def get_resource_metadata(self, resource_backend_id: str) -> dict | None:
        """Get backend-specific resource metadata for reporting to Waldur.

        Called by ``membership_sync`` mode to fetch backend-specific state
        (e.g., current QoS for SLURM). The returned dict is stored as
        resource metadata in Waldur Mastermind.

        Args:
            resource_backend_id: Backend identifier for the resource.

        Returns:
            Dict of metadata key-value pairs (e.g., ``{"qos": "normal"}``
            for SLURM). Keys should be meaningful to the Waldur UI.
            ``None`` when the backend cannot derive the metadata from the
            backend ID alone and writes it itself (at creation, or from
            ``on_async_order_done``): the status sync then leaves the value
            Waldur holds untouched instead of overwriting it.

        No-op guidance:
            Return an empty dict ``{}`` if no metadata is available.
        """

    # Capability flag: set to True for backends that apply an UPDATE order as a
    # whole (limits, plan and options together) through ``update_resource``
    # instead of the per-aspect ``set_resource_limits`` / ``update_resource_options``.
    handles_update_orders: bool = False

    def update_resource(
        self, waldur_resource: WaldurResource, order: OrderDetails
    ) -> str | None:
        """Apply an UPDATE order as a whole; used when ``handles_update_orders`` is set.

        Args:
            waldur_resource: The resource as Waldur holds it, before the update.
            order: The UPDATE order, carrying the new limits, plan and options.

        Returns:
            Target order ID when an async backend started a remote operation
            (tracked through ``check_pending_order``), None when the update
            completed synchronously.
        """
        del waldur_resource, order
        msg = f"{type(self).__name__} sets handles_update_orders but has no update_resource"
        raise NotImplementedError(msg)

    def on_async_order_done(
        self,
        order: OrderDetails,
        waldur_resource: WaldurResource,
        waldur_rest_client: AuthenticatedClient,
    ) -> None:
        """React to an async CREATE or UPDATE order whose remote operation succeeded.

        Called once, after ``check_pending_order`` returned True and before the
        order is marked done. Override to bring results of the remote operation
        back to Waldur (metadata, endpoints). The default does nothing.
        """
        del order, waldur_resource, waldur_rest_client

    def expects_target_event_subscriptions(self) -> bool:
        """Whether this backend opens event subscriptions on a target system.

        The event-mode watchdog retries a missing target subscription only when
        this is True. Override together with ``setup_target_event_subscriptions``.
        """
        return False

    def setup_target_event_subscriptions(
        self,
        source_offering: Offering,
        user_agent: str = "",
        global_proxy: str = "",
    ) -> list:
        """Set up event subscriptions on target systems for async order tracking.

        Override in backends that support async order creation and want instant
        notifications from the target system when orders complete.

        Args:
            source_offering: The source Waldur offering configuration.
            user_agent: User agent string for API calls.
            global_proxy: Optional proxy configuration.

        Returns:
            List of StompConsumer tuples for lifecycle management.
        """
        del source_offering, user_agent, global_proxy
        return []

    def check_pending_order(self, order_backend_id: str) -> bool:
        """Check if an async order on a remote system has completed.

        Called when a source order has a non-empty backend_id indicating
        an async creation was started on a remote backend.

        Args:
            order_backend_id: The source order's backend_id (= target order UUID)

        Returns:
            True if target order completed successfully, False if still pending.

        Raises:
            BackendError: If the target order failed/was cancelled.
        """
        del order_backend_id
        return True  # Default: no async orders, always "complete"

    def evaluate_pending_order(
        self,
        order: OrderDetails,
        waldur_rest_client: AuthenticatedClient,
    ) -> PendingOrderDecision:
        """Evaluate whether a pending-provider order should be accepted, rejected, or kept pending.

        Called each polling cycle for orders in PENDING_PROVIDER state, before
        the agent auto-approves them. Override in plugins to implement custom
        approval logic (e.g., wait for PI information, validate project data,
        or request a signed agreement from the customer).

        The order object carries project_uuid, customer_uuid, created_by_*,
        attributes, consumer/provider messages, and more.
        Use waldur_rest_client to fetch additional data from Waldur
        (e.g., project members and roles).

        Args:
            order: Full order details from Waldur.
            waldur_rest_client: Authenticated client for the Waldur API.

        Returns:
            ACCEPT  - approve the order (default, preserves current auto-approve behaviour).
            REJECT  - reject the order.
            PENDING - keep waiting; the order will be re-evaluated on the next cycle.
        """
        del order, waldur_rest_client
        return PendingOrderDecision.ACCEPT

    def list_resources(self) -> list[structures.BackendResourceInfo]:
        """List resources in the the backend."""
        resources = self.client.list_resources()
        return [
            structures.BackendResourceInfo(
                backend_id=resource.name, parent_id=resource.organization
            )
            for resource in resources
        ]

    def create_user_homedirs(self, usernames: set[str], umask: str = "0077") -> None:
        """Create homedirs for users and optionally apply filesystem quotas."""
        logger.info("Creating homedirs for users")
        quota_config = self._get_homedir_quota_config()
        homedir_base_path = self.backend_settings.get("homedir_base_path")

        for username in usernames:
            # Skip the (recurrent) homedir creation call when the directory is
            # already present. Only possible when the base path is configured;
            # otherwise the path can only be resolved via the password database,
            # which is not yet populated for a freshly provisioned user.
            homedir_exists = False
            if homedir_base_path:
                homedir_exists = (Path(homedir_base_path) / username).is_dir()

            if homedir_exists:
                logger.info("Homedir for user %s already exists, skipping creation", username)
            else:
                try:
                    logger.info("Creating homedir for the user %s with umask %s", username, umask)
                    self.client.create_linux_user_homedir(username, umask)
                    logger.info("Homedir for user %s has been created", username)
                except BackendError as err:
                    logger.exception(
                        "Unable to create user homedir for %s, reason: %s",
                        username,
                        err,
                    )
                    continue

            if quota_config is not None:
                try:
                    homedir_path = quota.get_user_homedir(username, homedir_base_path)
                    quota.apply_homedir_quota(self.client, username, homedir_path, quota_config)
                except Exception:
                    logger.exception(
                        "Failed to apply homedir quota for %s",
                        username,
                    )

    def apply_periodic_settings(
        self,
        resource_id: str,
        settings: dict,
        config: dict | None = None,
    ) -> dict:
        """Apply periodic usage-policy settings calculated by Waldur.

        Backends that support periodic limits override this method and set
        ``supports_periodic_settings = True``. The default implementation is a
        declared no-op that reports failure, so the caller can always relay a
        definite outcome to Waldur instead of silently dropping the request.

        Args:
            resource_id: Backend identifier of the resource to apply settings to.
            settings: Settings calculated by Waldur (fairshare, limits, resets).
            config: Optional backend-specific configuration override.

        Returns:
            Result dict with at least a ``success`` key; on failure an ``error``
            message explaining why.
        """
        del settings, config
        logger.warning(
            "Backend %s does not support periodic settings, skipping resource %s",
            type(self).__name__,
            resource_id,
        )
        return {
            "success": False,
            "error": f"Backend {type(self).__name__} does not support periodic settings",
            "commands_executed": [],
        }

    def _get_homedir_quota_config(self) -> quota.HomedirQuotaConfig | None:
        """Parse and return the homedir_quota config, or None if not configured."""
        raw = self.backend_settings.get("homedir_quota")
        if not raw:
            return None
        try:
            return quota.HomedirQuotaConfig(**raw)
        except Exception:
            logger.exception("Invalid homedir_quota configuration")
            return None

    @abstractmethod
    def _collect_resource_limits(
        self, waldur_resource: WaldurResource
    ) -> tuple[dict[str, int], dict[str, int]]:
        """Collect and convert resource limits for both backend and Waldur.

        Called during resource creation (``order_process`` mode) to translate
        Waldur resource limits into backend-native limits. Each component's
        ``unit_factor`` (from ``backend_components``) is used for conversion:
        ``backend_value = waldur_value * unit_factor``.

        Args:
            waldur_resource: The Waldur resource containing requested limits.

        Returns:
            A tuple of two dicts:
            - **backend_limits**: Limits in backend-native units for setting on the
              backend (e.g., ``{"cpu": 60000, "mem": 61440}`` in SLURM minutes).
            - **waldur_limits**: Limits in Waldur units to store back in Waldur
              (e.g., ``{"cpu": 1, "mem": 1}`` in k-Hours/GB-Hours).

        No-op guidance:
            Return ``({}, {})`` if your backend does not support resource limits.
        """

    def pull_resources(
        self,
        waldur_resources: list[WaldurResource],
        include_usage: bool = True,
        strict: bool = False,
    ) -> dict[str, tuple[WaldurResource, structures.BackendResourceInfo]]:
        """Pull data of resources available in the backend.

        ``include_usage=False`` skips the usage report: membership sync never
        reads it, and a failing report (an accounting query the execution mode
        cannot serve, a slow slurmdbd) used to drop the resource from the report
        and silently skip the membership change. The flag is thread-local for
        the duration of this call (see ``_PULL_STATE``) rather than threaded
        through ``pull_resource`` / ``_pull_backend_resource``, so the many
        plugin overrides of those two keep their signatures and their own
        behaviour; only the default ``_pull_backend_resource`` honours it.

        ``strict=True`` raises instead of dropping a resource that could not be
        pulled. A caller that decides something by *absence* -- the teardown
        reads "not in the report" as "the user has no association there" --
        cannot tell a failed pull from an empty one, and would acknowledge a
        deletion while the association is still live. Such callers ask for the
        whole report or none of it, and retry on the next cycle.

        Like ``include_usage`` it is thread-local rather than a parameter of
        ``pull_resource``: the default ``pull_resource`` catches everything and
        returns None, so a failure never reaches the loop below and the flag has
        to be readable from inside that except. A resource the backend simply
        does not have still drops out quietly -- that is a real absence, and the
        only thing a strict caller wanted distinguished from it is a failure.
        """
        report = {}
        previous = _pull_include_usage()
        previous_strict = _pull_strict()
        _PULL_STATE.include_usage = include_usage
        _PULL_STATE.strict = strict
        try:
            for waldur_resource in waldur_resources:
                backend_id = waldur_resource.backend_id
                try:
                    backend_resource_info = self.pull_resource(waldur_resource)
                    if backend_resource_info is not None:
                        report[backend_id] = (waldur_resource, backend_resource_info)
                except Exception as e:
                    if strict:
                        msg = f"Unable to pull resource {backend_id}: {e}"
                        raise BackendError(msg) from e
                    logger.exception("Error while pulling resource [%s]: %s", backend_id, e)
        finally:
            _PULL_STATE.include_usage = previous
            _PULL_STATE.strict = previous_strict
        return report

    def get_membership_sync_report(
        self,
        waldur_resource: WaldurResource,  # noqa: ARG002
    ) -> list[dict] | None:
        """Per-grant sync states for the resource, or None when unsupported.

        Backends that can confirm which role grants actually landed on
        the provider side (e.g. the rancher-kc-crd plugin reading CR
        status) return a list of entries shaped for the Waldur
        ``set_membership_sync_statuses`` endpoint:
        ``{username, scope_type, resource_project_uuid?, role_name,
        state, message?}``. The membership processor posts the report
        after each resource sync when the offering opted in via the
        ``enable_membership_sync_status`` plugin option. Returning None
        (the default) keeps the backend silent.
        """
        return None

    def strict_pull_requested(self) -> bool:
        """Whether the pull running right now asked to fail loudly.

        An override of ``pull_resource`` that catches its own errors has to
        consult this and re-raise. Returning None instead tells a strict caller
        "this resource has no users", which is the ambiguity the flag exists to
        remove -- and for the teardown path it means releasing an account whose
        association is still live.
        """
        return _pull_strict()

    def include_usage_requested(self) -> bool:
        """Whether the pull running right now wants the usage report.

        An override of ``pull_resource`` that fetches usage has to consult this, for
        the same reason ``strict_pull_requested`` exists: the flag cannot travel
        through the signature without breaking every existing override, and only the
        default ``_pull_backend_resource`` honours it on its own. Membership sync
        passes ``include_usage=False`` and never reads what it asked to skip, so a
        backend that ignores the flag spends its accounting calls -- a Prometheus
        query per component, an API round trip -- on every sync cycle for nothing.
        True outside a pull.
        """
        return _pull_include_usage()

    def bind_waldur_client(self, waldur_rest_client: AuthenticatedClient) -> None:
        """Keep the processor's Waldur client (``wants_waldur_client``)."""
        self.waldur_rest_client = waldur_rest_client

    def pull_resource(
        self, waldur_resource: WaldurResource
    ) -> structures.BackendResourceInfo | None:
        """Pull resource from backend."""
        try:
            backend_id = waldur_resource.backend_id
            if not backend_id:
                logger.warning("Backend ID is missing for resource %s", waldur_resource.name)
                return None
            backend_resource_info = self._pull_backend_resource(backend_id)
            if backend_resource_info is None:
                return None
        except Exception:
            if _pull_strict():
                # This except is what made absence ambiguous: the resource left
                # the report whether the backend said "no such resource" or
                # "I could not answer". Only the second is an error, and for a
                # caller deciding by absence it has to travel.
                raise
            logger.exception("Error while pulling resource [%s]", backend_id)
            return None
        else:
            return backend_resource_info

    def recreate_missing_resource(self, waldur_resource: WaldurResource) -> bool:
        """Recreate the backend resource if it is missing, keeping its backend ID.

        Used for forced reconciliation when the backend has lost state
        (e.g. a wiped SLURM database) and accounts known to Waldur need
        to be restored on the backend.

        Returns:
            True if the resource was recreated, False if it already exists
            or has no backend ID to recreate.

        Raises:
            BackendError: If the existence check or the creation fails.
        """
        resource_backend_id = waldur_resource.backend_id
        if not resource_backend_id:
            logger.warning(
                "Skipping resource %s: no backend_id, nothing to recreate",
                waldur_resource.uuid,
            )
            return False
        if self.client.get_resource(resource_backend_id) is not None:
            return False
        logger.info(
            "Backend resource %s is missing, recreating it",
            resource_backend_id,
        )
        self.create_resource_with_id(waldur_resource, resource_backend_id)
        return True

    def _pull_backend_resource(
        self, resource_backend_id: str
    ) -> structures.BackendResourceInfo | None:
        """Pull resource data from the backend.

        The usage report is skipped while ``pull_resources(..., include_usage=False)``
        is running; see there.
        """
        logger.info("Pulling resource %s", resource_backend_id)
        resource_backend_info = self.client.get_resource(resource_backend_id)

        if resource_backend_info is None:
            logger.warning("There is no resource with ID %s in the backend", resource_backend_id)
            return None

        users = self.client.list_resource_users(resource_backend_id)

        report = self._get_usage_report([resource_backend_id]) if _pull_include_usage() else {}
        usage = report.get(resource_backend_id)

        if usage is None:
            empty_usage = dict.fromkeys(self.backend_components, 0)
            usage = {"TOTAL_ACCOUNT_USAGE": empty_usage}

        return structures.BackendResourceInfo(
            users=users,
            usage=usage,
        )

    def has_prepaid_components(self) -> bool:
        """Return True if any backend component is marked as prepaid.

        Override in backends that support prepaid billing to enable
        duration-aware limit calculation.
        """
        return False

    def sync_resource_end_date(
        self,
        waldur_resource: WaldurResource,
        waldur_rest_client: AuthenticatedClient,
    ) -> None:
        """Sync resource end_date between source and target systems.

        No-op by default. Override in backends that manage end_date
        synchronization (e.g., Waldur-to-Waldur federation).
        """
        del waldur_resource, waldur_rest_client

    def sync_project_end_date(
        self,
        waldur_resource: WaldurResource,
        waldur_rest_client: AuthenticatedClient,
        source_project: Project | None = None,
    ) -> None:
        """Sync the project's end_date between source and target systems.

        No-op by default. Override in backends that manage project end_date
        synchronization (e.g., Waldur-to-Waldur federation). ``source_project``
        is the source project pre-fetched by core (see ``requires_source_project``).
        """
        del waldur_resource, waldur_rest_client, source_project

    def sync_resource_limits(
        self,
        waldur_resource: WaldurResource,
        waldur_rest_client: AuthenticatedClient,
    ) -> None:
        """Reconcile the resource limits between the backend and Waldur.

        Default: the backend is the source of truth; pull its limits into the
        Waldur resource. Override in backends that manage limits differently
        (e.g. Waldur federation, which can disable this via ``limit_sync_direction``).
        """
        from waldur_site_agent.common.utils import sync_waldur_resource_limits  # noqa: PLC0415

        sync_waldur_resource_limits(self, waldur_rest_client, waldur_resource)

    def sync_resource_effective_id(
        self,
        waldur_resource: WaldurResource,
        waldur_rest_client: AuthenticatedClient,
    ) -> None:
        """Sync effective_id from the backend to the source Waldur instance.

        No-op by default. Override in backends where a downstream provider
        assigns a backend_id that should be reflected as effective_id on
        the source resource (e.g., Waldur-to-Waldur federation).
        """
        del waldur_resource, waldur_rest_client

    def _pre_delete_resource(self, waldur_resource: WaldurResource) -> None:
        """Perform actions before deleting the resource in the backend.

        Called by ``delete_resource`` before the backend resource is removed.
        Override to perform cleanup (e.g., SLURM cancels active jobs and
        removes all user associations).

        Args:
            waldur_resource: Resource data from Waldur marketplace.
        """
        del waldur_resource

    def delete_resource(
        self,
        waldur_resource: WaldurResource,
        **kwargs: str,
    ) -> str | None:
        """Delete resource from the backend.

        If ``soft_delete`` is enabled in backend_settings, the resource account
        is preserved but made unusable: jobs are cancelled, users are removed,
        and limits are zeroed. This allows later restoration with the same
        backend_id.

        Returns:
            Target order UUID when an async backend submits a remote order.
            None when deletion completed synchronously or was skipped.
        """
        resource_backend_id = waldur_resource.backend_id
        if not resource_backend_id.strip():
            logger.warning("Empty backend_id for resource, skipping deletion")
            return None

        if self.client.get_resource(resource_backend_id) is None:
            logger.warning(
                "No resource with ID %s is in %s", resource_backend_id, self.backend_type
            )
            return None

        soft_delete = self.backend_settings.get("soft_delete", False)

        self._pre_delete_resource(waldur_resource)

        if soft_delete:
            logger.info(
                "Soft-deleting resource %s: zeroing limits instead of removing account",
                resource_backend_id,
            )
            zero_limits = dict.fromkeys(self.backend_components, 0)
            self.set_resource_limits(resource_backend_id, zero_limits)
        else:
            self._delete_resource_safely(resource_backend_id)

            if "project_slug" in kwargs:
                project_backend_id = self._get_project_backend_id(kwargs["project_slug"])
                if (
                    len(
                        [
                            resource
                            for resource in self.client.list_resources()
                            if resource.organization == project_backend_id
                            and resource.name != project_backend_id
                        ]
                    )
                    == 0
                ):
                    self._delete_resource_safely(project_backend_id)

        self.post_delete_resource(waldur_resource)
        return None

    def post_delete_resource(
        self,
        waldur_resource: WaldurResource,
    ) -> None:
        """Perform actions after resource deletion on the backend.

        Called by ``delete_resource`` after the backend resource is removed.
        Override to perform post-deletion tasks (e.g., deleting child offerings
        linked to the deleted resource).

        Args:
            waldur_resource: Resource data from Waldur marketplace.
        """
        del waldur_resource

    def _delete_resource_safely(self, resource_backend_id: str) -> None:
        if self.client.get_resource(resource_backend_id):
            logger.info(
                "Deleting the resource with ID %s from %s", resource_backend_id, self.backend_type
            )
            self.client.delete_resource(resource_backend_id)
        else:
            logger.warning(
                "No resource with ID %s is in %s", resource_backend_id, self.backend_type
            )

    def _create_backend_resource(
        self,
        resource_backend_id: str,
        resource_name: str,
        resource_organization: str,
        resource_parent_name: str | None = None,
    ) -> bool:
        logger.info(
            "Creating resource %s in %s backend (backend ID = %s)",
            resource_name,
            self.backend_type,
            resource_backend_id,
        )
        with _create_lock(resource_backend_id):
            if self.client.get_resource(resource_backend_id) is None:
                try:
                    self.client.create_resource(
                        name=resource_backend_id,
                        description=resource_name,
                        organization=resource_organization,
                        parent_name=resource_parent_name,
                    )
                except DuplicateResourceError:
                    # Created by someone else since the check: another agent
                    # process, or another tool on the cluster.
                    logger.info(
                        "The resource with ID %s was created in the cluster meanwhile",
                        resource_backend_id,
                    )
                    return False
                return True
        logger.info("The resource with ID %s already exists in the cluster", resource_backend_id)
        return False  # Return False if resource isn't created

    def create_resource(
        self,
        waldur_resource: WaldurResource,
        user_context: dict | None = None,
    ) -> structures.BackendResourceInfo:
        """Create resource on the backend.

        Creates necessary objects and resources and sets up resource limits.

        Args:
            waldur_resource: Resource data from Waldur marketplace
            user_context: Optional user context including team members and offering users
        """
        logger.info("Creating resource in the backend")

        # Generate backend ID
        resource_backend_id = self._get_resource_backend_id(waldur_resource.slug)

        # Create resource with generated ID
        return self.create_resource_with_id(waldur_resource, resource_backend_id, user_context)

    @abstractmethod
    def _pre_create_resource(
        self,
        waldur_resource: WaldurResource,
        user_context: dict | None = None,
    ) -> None:
        """Perform actions prior to resource creation on the backend.

        Called by ``create_resource_with_id`` before the backend resource is created.
        Use this to set up prerequisite structures (e.g., SLURM creates parent
        customer and project accounts in its hierarchy).

        Args:
            waldur_resource: Resource data from Waldur marketplace.
            user_context: Optional dict with team members, offering users,
                and pre-resolved data (plan_quotas, ssh_keys).

        Raises:
            BackendError: If prerequisite setup fails (aborts resource creation).

        No-op guidance:
            Use ``pass`` if no pre-creation setup is needed.
        """

    def create_resource_with_id(
        self,
        waldur_resource: WaldurResource,
        resource_backend_id: str,
        user_context: dict | None = None,
    ) -> structures.BackendResourceInfo:
        """Create resource with a specific backend ID.

        This method creates a resource with a predetermined backend ID,
        without any retry logic or uniqueness checking. The calling code
        (typically the processor) is responsible for ensuring the ID is unique.

        Args:
            waldur_resource: Resource data from Waldur marketplace
            resource_backend_id: The specific backend ID to use for the resource
            user_context: Optional user context including team members and offering users

        Returns:
            Created backend resource information

        Raises:
            DuplicateResourceError: If the ID is taken by something that was not
                created for this resource
            BackendNotReadyError: If it cannot be told whether it was
            BackendError: If resource creation fails
        """
        logger.info("Creating resource in the backend with ID: %s", resource_backend_id)

        # Actions prior to resource creation
        self._pre_create_resource(waldur_resource, user_context)

        # Create resource with specific ID
        project_backend_id = self._get_project_backend_id(waldur_resource.project_slug)
        created = self._create_backend_resource(
            resource_backend_id,
            self._get_backend_resource_description(waldur_resource),
            project_backend_id,
            project_backend_id,
        )
        # Only an order Waldur has no backend ID for can have been interrupted before
        # recording it. With one recorded, the resource is live: leave it alone.
        recorded = isinstance(waldur_resource.backend_id, str) and waldur_resource.backend_id
        if not created and (
            recorded or not self._is_created_for(resource_backend_id, waldur_resource)
        ):
            raise DuplicateResourceError(resource_backend_id)

        # Prerequisites named after the backend ID run only now that the ID is
        # known to be accepted, so a rejected attempt leaves nothing behind.
        if created:
            self._on_backend_resource_created(resource_backend_id, waldur_resource)
        else:
            logger.info(
                "Adopting %s, created for resource %s by an earlier attempt",
                resource_backend_id,
                waldur_resource.uuid,
            )
            self._on_backend_resource_adopted(resource_backend_id, waldur_resource)

        # Setup limits
        waldur_limits = self._setup_resource_limits(resource_backend_id, waldur_resource)
        backend_resource_info = structures.BackendResourceInfo(
            backend_id=resource_backend_id,
            limits=waldur_limits,
        )

        # Actions after resource creation
        self.post_create_resource(backend_resource_info, waldur_resource, user_context)
        return backend_resource_info

    def _get_backend_resource_description(self, waldur_resource: WaldurResource) -> str:
        """Description the backend resource is created with: the resource's name.

        Override together with ``_is_created_for`` to record in it which Waldur
        resource the backend resource belongs to.
        """
        return waldur_resource.name

    def _is_created_for(self, resource_backend_id: str, waldur_resource: WaldurResource) -> bool:
        """Whether an existing backend resource was created for this Waldur resource.

        An order interrupted before Waldur recorded the backend ID is processed
        again with no backend ID, and finds what its first attempt created. Return
        True for that one, and ``create_resource_with_id`` finishes setting it up
        instead of taking the ID for somebody else's. Raise ``BackendNotReadyError``
        when it cannot be told, which leaves the order to a later cycle: "no" would
        have a second resource created, and ``BackendError`` would err the order.

        Default: False, for backends that do not record the owner.
        """
        del resource_backend_id, waldur_resource
        return False

    def _setup_resource_limits(
        self, resource_backend_id: str, waldur_resource: WaldurResource
    ) -> dict[str, int]:
        """Setup resource limits for the resource in backend."""
        resource_backend_limits, waldur_limits = self._collect_resource_limits(waldur_resource)

        if not resource_backend_limits:
            logger.info("Skipping setting of limits")
            return {}

        # Convert limits for logging (skip keys not in backend_components,
        # e.g. when ComponentMapper expands source to target components)
        converted_limits = {
            key: value // self.backend_components[key].get("unit_factor", 1)
            for key, value in resource_backend_limits.items()
            if key in self.backend_components
        }

        limits_str = utils.prettify_limits(
            converted_limits or resource_backend_limits, self.backend_components
        )
        logger.info("Setting resource backend limits to: \n%s", limits_str)
        self.client.set_resource_limits(resource_backend_id, resource_backend_limits)
        return waldur_limits

    def _on_backend_resource_created(
        self, resource_backend_id: str, waldur_resource: WaldurResource
    ) -> None:
        """Perform actions once the backend resource has been created.

        Called by ``create_resource_with_id`` right after the backend accepted
        ``resource_backend_id`` and before limits are set. Use this for
        anything later operations address by the backend ID (e.g., SLURM's LDAP
        project group, project directory and per-account QoS).

        Do not do this in ``_pre_create_resource``: the uniqueness retry calls
        it for every candidate ID, including the ones the backend then rejects,
        so it would leave a prerequisite behind for each rejected name.

        Args:
            resource_backend_id: The backend ID the resource was created with;
                the value persisted as the resource's ``backend_id``.
            waldur_resource: Resource data from Waldur marketplace.
        """
        del resource_backend_id, waldur_resource

    def _on_backend_resource_adopted(
        self, resource_backend_id: str, waldur_resource: WaldurResource
    ) -> None:
        """Perform actions once a backend resource of an earlier attempt is adopted.

        The earlier attempt may have stopped anywhere after creating it, so by
        default everything done for a new resource is done again.
        """
        self._on_backend_resource_created(resource_backend_id, waldur_resource)

    def post_create_resource(
        self,
        resource: structures.BackendResourceInfo,
        waldur_resource: WaldurResource,
        user_context: dict | None = None,
    ) -> None:
        """Perform actions after resource creation on the backend.

        Called by ``create_resource_with_id`` after the resource is created and
        limits are set. Override to perform post-creation tasks (e.g., SLURM
        creates home directories for users proactively).

        To push metadata back to Waldur, set ``resource.backend_metadata``
        to a dict. The processor will push it via the Waldur API.

        Args:
            resource: The newly created backend resource info (includes backend_id, limits).
            waldur_resource: Original resource data from Waldur marketplace.
            user_context: Optional dict with team members and offering users.
        """
        # Not used in base implementation
        del resource, waldur_resource, user_context

    def add_users_to_resource(
        self, waldur_resource: WaldurResource, user_ids: set[str], **kwargs: dict
    ) -> set[str]:
        """Add specified users to the resource on the backend.

        Every user is tried, so one failure does not block the rest. Returns an
        ``AddedUsers`` set of the users added; its ``failed`` lists the users
        whose ``add_user`` raised, with the cause; membership sync logs them at
        ERROR and retries them on the next pass, leaving the resource state
        alone. A user who
        raises ``UserNotProvisionedError`` (not in the IdP yet) is skipped and
        retried on the next pass.
        """
        del kwargs
        resource_backend_id = waldur_resource.backend_id
        if len(user_ids) < 1:
            logger.info("No new users to add")
            return AddedUsers()

        logger.info(
            "Adding %s users to resource %s on backend: %s",
            len(user_ids),
            resource_backend_id,
            " ,".join(user_ids),
        )
        added_users = set()
        failed_users: dict[str, str] = {}
        for username in user_ids:
            try:
                succeeded = self.add_user(waldur_resource, username)
                if succeeded:
                    added_users.add(username)
            except UserNotProvisionedError as e:
                # Not in the identity provider yet (no first sign-in): retried on
                # the next pass, not a backend failure.
                logger.warning(
                    "User %s is not provisioned for resource %s yet, will retry: %s",
                    username,
                    resource_backend_id,
                    e,
                )
            except BackendError as e:
                failed_users[username] = str(e)
                logger.exception(
                    "Unable to add user %s to resource %s, details: %s",
                    username,
                    resource_backend_id,
                    e,
                )

        return AddedUsers(added_users, failed_users)

    def add_user(self, waldur_resource: WaldurResource, username: str, **kwargs: str) -> bool:
        """Add association between user and backend resource if it doesn't exists.

        Contract for overrides, as for ``remove_user``: return True when the
        association exists afterwards and False when there was nothing to add
        (a blank username). An association that could not be created must
        **raise** BackendError -- False is read as a benign skip, so a failure
        folded into it would report the user as handled.
        """
        del kwargs  # Used by subclass overrides (e.g. WaldurBackend for role_name)
        resource_backend_id = waldur_resource.backend_id
        if not resource_backend_id.strip():
            message = "Empty backend ID for resource"
            raise BackendError(message)

        logger.info("Adding user %s to resource %s", username, resource_backend_id)
        if not username:
            logger.warning("Username is blank, skipping creation of association")
            return False

        if not self.client.get_association(username, resource_backend_id):
            logger.info("Creating association between %s and %s", username, resource_backend_id)
            try:
                self.client.create_association(
                    username,
                    resource_backend_id,
                    self.backend_settings.get("default_account", "root"),
                )
                logger.info("Created association between %s and %s", username, resource_backend_id)
            except BackendError as err:
                msg = (
                    f"Unable to create association between {username} and "
                    f"{resource_backend_id}: {err}"
                )
                raise BackendError(msg) from err
        else:
            logger.info("Association already exists, skipping creation")
        return True

    def remove_users_from_resource(
        self, waldur_resource: WaldurResource, usernames: set[str], **kwargs: dict
    ) -> list[str]:
        """Remove specified users from the resource on the backend.

        Returns the usernames that are no longer associated with the resource:
        those removed here, plus any a backend knows were never associated at
        all. A name left out is one the caller must treat as still associated --
        core releases a departed account only against this list, so a per-user
        failure (caught below so one bad user does not stop the rest) keeps that
        account until a later cycle removes it for real. The result is a
        ``RemovedUsers`` list whose ``failed`` maps those users to the cause,
        which membership sync logs at ERROR without changing the resource state.
        """
        del kwargs
        resource_backend_id = waldur_resource.backend_id
        if len(usernames) < 1:
            logger.info("No users to remove")
            return RemovedUsers()

        logger.info(
            "Removing %s users from resource %s on backend: %s",
            len(usernames),
            resource_backend_id,
            " ,".join(usernames),
        )
        removed_users = []
        failed_users: dict[str, str] = {}
        for username in usernames:
            try:
                succeeded = self.remove_user(waldur_resource, username)
                if succeeded:
                    removed_users.append(username)
            except BackendError as e:
                failed_users[username] = str(e)
                logger.exception(
                    "Unable to remove user %s from resource %s, details: %s",
                    username,
                    resource_backend_id,
                    e,
                )
        return RemovedUsers(removed_users, failed_users)

    def _pre_delete_user_actions(self, resource_backend_id: str, username: str) -> None:
        """Perform actions before removing the user from the resource.

        Called by ``remove_user`` before deleting the user-resource association.
        Override to perform per-user cleanup (e.g., cancelling active jobs).

        Args:
            resource_backend_id: Backend identifier for the resource.
            username: Username to be removed.
        """
        del resource_backend_id, username

    def remove_user(self, waldur_resource: WaldurResource, username: str, **kwargs: str) -> bool:
        """Delete association between user and backend resource if it exists.

        Contract for overrides: return True when an association was removed and
        False when there was nothing to remove (no association, user unknown to
        the backend, nothing to re-sync). A removal that was attempted and
        failed must **raise** BackendError -- callers treat False as benign, so
        a failure folded into it would let core acknowledge a deletion while the
        association still exists.
        """
        del kwargs  # Used by subclass overrides (e.g. WaldurBackend for role_name)
        resource_backend_id = waldur_resource.backend_id
        if not resource_backend_id.strip():
            message = "Empty resource backend ID"
            raise BackendError(message)

        logger.info("Removing user %s from resource %s", username, resource_backend_id)

        if not self.client.get_association(username, resource_backend_id):
            return False
        logger.info("Deleting association between %s and %s", username, resource_backend_id)
        try:
            self._pre_delete_user_actions(resource_backend_id, username)
            self.client.delete_association(username, resource_backend_id)
        except BackendError as err:
            msg = (
                f"Unable to delete association between {username} and "
                f"{resource_backend_id}: {err}"
            )
            raise BackendError(msg) from err
        return True

    def update_user_attributes(self, username: str, attributes: dict) -> None:
        """Forward user profile attribute updates to the backend.

        Called when Waldur publishes an OFFERING_USER attribute_update event.
        Override in backends that need to sync user attributes.

        Args:
            username: The username of the user whose attributes changed.
            attributes: Dict of user profile attributes to forward.
        """
        del username, attributes

    def sync_offering_user_usernames(
        self,
        waldur_a_offering_uuid: str,
        waldur_rest_client: AuthenticatedClient,
    ) -> bool:
        """Pull offering user usernames from backend and update on Waldur A.

        Override in backends where the backend assigns its own usernames
        to offering users (e.g., Waldur federation). Default: no-op.

        Args:
            waldur_a_offering_uuid: UUID of the offering on Waldur A.
            waldur_rest_client: Authenticated client for Waldur A API.

        Returns:
            True if any usernames were updated, False otherwise.
        """
        del waldur_a_offering_uuid, waldur_rest_client
        return False

    def sync_resource_project(
        self,
        waldur_resource: WaldurResource,
        source_project: Project | None = None,
    ) -> None:
        """Sync project metadata (e.g. description) from Waldur to the backend.

        Called once per resource during membership sync. Override in backends
        that manage their own projects (e.g., Waldur federation). Default: no-op.

        ``source_project`` is the pre-fetched source project, supplied by core
        when ``requires_source_project`` is True so overrides can read project
        fields not carried on the resource (e.g. OECD FOS code, industry flag)
        without calling Waldur themselves. ``None`` when not needed or the fetch
        failed.
        """
        del waldur_resource, source_project

    def sync_resource_key_assignees(
        self, waldur_resource: WaldurResource, assignments: dict[str, str | None]
    ) -> None:
        """Apply who each of the resource's API keys is assigned to.

        Called when ``requires_resource_key_assignees`` is True and the offering
        manages its keys one by one: on every membership sync of the resource (except
        one restricted for its members, whose members are all removed), and after a
        key is created. ``assignments`` maps the client_id of every key the resource
        holds (deleted keys, and requested ones with no client_id yet, left out) to its
        assignee's offering username -- the name the membership sync adds them under --
        or to None when the key is assigned to nobody, or to someone with no actionable
        offering user or no username yet. The map is complete: a client_id missing
        from it is not a key of the resource. Default: no-op.
        """
        del waldur_resource, assignments

    def initial_password(self, username: str) -> str | None:
        """Return the password the backend created ``username``'s account with.

        Called when ``issues_initial_passwords`` is True, for each member of a synced
        resource whose offering user has no initial password stored in Waldur yet.
        Answer only for an account the backend itself created with that password: a
        value Waldur shows the person has to be one that worked when it was set. None
        for anyone else, which leaves Waldur without one. Default: None.
        """
        del username
        return None

    def process_existing_users(self, existing_users: set[str]) -> None:
        """Process existing users on the backend.

        This method can be overridden by subclasses to implement
        specific logic for processing existing users.
        """
        del existing_users

    def reconcile_existing_user_roles(
        self,
        waldur_resource: WaldurResource,
        existing_users: set[str],
        user_roles: dict,
        user_cuids: dict,
    ) -> None:
        """Reconcile target-side role grants for users present on both A and B.

        Override in backends where the target system has its own project-scope
        role model (e.g. Waldur federation). Default: no-op.

        Args:
            waldur_resource: The Waldur A resource being processed.
            existing_users: Set of usernames already on both A and B.
            user_roles: Mapping of username -> Waldur role name (from Waldur A).
            user_cuids: Mapping of username -> CUID, for identity resolution.
        """
        del waldur_resource, existing_users, user_roles, user_cuids

    def set_resource_limits(
        self, resource_backend_id: str, limits: dict[str, int]
    ) -> str | None:
        """Set limits for the resource on the backend.

        Converts Waldur-unit limits to backend-native units using each
        component's ``unit_factor``, then floors each to the component's
        ``decimal_places`` (default 0, an integer), logging any value that loses
        part of itself (see ``waldur_site_agent.common.limit_precision``).

        Returns:
            Target order UUID when an async backend submits a remote order.
            None when limits were applied synchronously.
        """
        converted_limits = {
            key: fit_limit(
                key,
                value * self.backend_components.get(key, {}).get("unit_factor", 1),
                self.backend_components.get(key, {}).get("decimal_places", 0),
            )
            for key, value in limits.items()
        }
        # A component with ``decimal_places`` hands its client a float: declaring it
        # is the operator saying that client can take one.
        self.client.set_resource_limits(
            resource_backend_id, cast("dict[str, int]", converted_limits)
        )
        return None

    def update_resource_options(
        self, waldur_resource: WaldurResource, new_options: dict
    ) -> bool:
        """Apply resource options changed through an UPDATE order.

        Waldur creates such an order, carrying ``new_options`` in its attributes,
        when an offering sets ``create_orders_on_resource_option_change`` and a
        consumer edits a resource option. Waldur writes the options onto the
        resource only once the order is done, so a backend that enforces an
        option has to act here, before that.

        The default acts on nothing and says so, which keeps an offering whose
        options are informational working as before. A release change is the
        exception: its ``new_options`` hold ``release_version``, and a backend
        that does not act on it fails the order (see ``supports_release_changes``).

        Args:
            waldur_resource: The resource as Waldur holds it, old options included.
            new_options: The options the order sets, as Waldur sent them.

        Returns:
            True when the backend applied the options, False when it does not
            act on resource options.
        """
        del waldur_resource, new_options
        return False

    def get_resource_limits(self, resource_backend_id: str) -> dict[str, int]:
        """Get limits for the resource on the backend."""
        return self.client.get_resource_limits(resource_backend_id)

    def get_resource_user_limits(self, resource_backend_id: str) -> dict[str, dict[str, int]]:
        """Get limits for the resource users on the backend."""
        return self.client.get_resource_user_limits(resource_backend_id)

    def set_resource_user_limits(
        self, resource_backend_id: str, username: str, limits: dict[str, int]
    ) -> None:
        """Set limits for a specific user in a resource on the backend."""
        logger.info(
            "Setting user %s limits to %s for resource %s", username, limits, resource_backend_id
        )
        self.client.set_resource_user_limits(resource_backend_id, username, limits)

    def prune_unknown_resource_keys(self, resource_backend_id: str, keep: list[str]) -> None:
        """Drop the resource's backend keys that Waldur does not hold.

        Called at provisioning, before any key is minted, and only with a known set
        the caller could actually read — ``None`` there means unknown, and nothing
        is pruned rather than everything.

        A backend whose keys only ever exist because it just made them has no
        residue to clear, so the default does nothing. Not abstract for that reason:
        implementing it is the exception, not the contract.
        """
        del resource_backend_id, keep

    # --- per-key API key lifecycle (supports_resource_api_key_lifecycle) --------
    #
    # Not abstract: only backends that set the flag implement them, and the agent
    # never calls them otherwise. Each one applies the change to the backend and
    # returns; the caller reports the result to Waldur. Each must be safe to run
    # again after it already succeeded, because the reconciliation sweep replays a
    # command whose acknowledgement never reached Waldur.
    #
    # ``limits`` maps a component type to a limit in Waldur units (0 = no limit).
    # ``allowed_models`` lists the models the key may call: ``["*"]`` (ALL_MODELS on
    # its own) is every model, an empty list is none, anything else is those names.
    # None, which a Waldur older than ``["*"]`` still sends, also means every model.
    # It is the key's effective list: Waldur narrows the key's own list by its
    # resource's model selection before sending it, so ``["*"]`` reaches a backend
    # only when neither restricts anything.
    # A backend that cannot honour a setting it is given must raise rather than
    # accept it silently: the key would otherwise be reported as restricted when it
    # is not. The empty list is such a setting: Waldur shows that key as having no
    # models.
    #
    # ``rotate_resource_key`` of a backend with the lifecycle also takes ``limits``
    # and ``allowed_models`` as keywords: the key's own settings, for a rotation that
    # has to mint a key the backend lost. ``limits`` is a dict whenever Waldur's
    # settings are known; both None means they could not be read. It takes
    # ``resource_limits`` too, as ``mint_resource_key`` does, when Waldur's resource
    # was read.

    def mint_resource_key(
        self,
        resource_backend_id: str,
        reserved_client_ids: list[str],
        limits: dict | None = None,
        allowed_models: list[str] | None = None,
        resource_limits: dict | None = None,
    ) -> dict:
        """Create one more key for the resource and apply it, leaving the others alone.

        Returns ``{"client_id": ..., "api_key": ...}``. ``reserved_client_ids`` are
        identifiers Waldur already holds for the resource, deleted keys included; the
        new key must not take one of them, since Waldur attributes usage by client_id
        and refuses a reused one. A key minted onto a paused resource must not serve
        until the resource is restored.

        ``resource_limits`` are the resource's limits as Waldur holds them (None when
        not read), for a backend that caps a key by its resource's limits as well as
        its own; a backend that does not can ignore them.
        """
        del resource_backend_id, reserved_client_ids, limits, allowed_models, resource_limits
        msg = f"{type(self).__name__} does not mint individual API keys"
        raise NotImplementedError(msg)

    def pause_resource_key(self, client_id: str, resource_backend_id: str) -> None:
        """Stop one key from serving; the resource and its other keys are untouched.

        The key keeps its value, and stays paused when the resource is paused and
        restored around it.
        """
        del client_id, resource_backend_id
        msg = f"{type(self).__name__} does not pause individual API keys"
        raise NotImplementedError(msg)

    def resume_resource_key(
        self,
        client_id: str,
        resource_backend_id: str,
        limits: dict | None = None,
        allowed_models: list[str] | None = None,
    ) -> None:
        """Lift a key's own pause and apply the settings it carries.

        The settings travel with the resume because they may have been edited while
        the key was paused. A key of a paused resource stays held until the resource
        is restored.
        """
        del client_id, resource_backend_id, limits, allowed_models
        msg = f"{type(self).__name__} does not resume individual API keys"
        raise NotImplementedError(msg)

    def delete_resource_key(self, client_id: str, resource_backend_id: str) -> None:
        """Revoke one key for good. Deleting a key that is already gone succeeds."""
        del client_id, resource_backend_id
        msg = f"{type(self).__name__} does not delete individual API keys"
        raise NotImplementedError(msg)

    def update_resource_key(
        self,
        client_id: str,
        resource_backend_id: str,
        limits: dict | None = None,
        allowed_models: list[str] | None = None,
    ) -> None:
        """Apply a key's limits and model allowlist."""
        del client_id, resource_backend_id, limits, allowed_models
        msg = f"{type(self).__name__} does not configure individual API keys"
        raise NotImplementedError(msg)

    def get_resource_key_usage_report(
        self, resource_backend_ids: list[str]
    ) -> dict[str, dict[str, dict[str, float]] | None]:
        """Return the current month's usage per API key (supports_resource_api_key_usage).

        Maps a resource backend id to ``{client_id: {component: usage}}``, in Waldur
        units, with the same components ``_get_usage_report`` reports for the resource.
        Summed over the keys, the figures equal the resource total that report holds.
        A resource whose usage the backend cannot attribute to keys maps to None,
        which is different from ``{}`` — no usage at all this month.
        """
        del resource_backend_ids
        return {}

    def get_resource_key_daily_usage_report(
        self, resource_backend_ids: list[str]
    ) -> dict[str, dict[str, dict[str, dict[str, float]]] | None]:
        """The current month's usage per API key and UTC day (``supports_daily_usage``).

        Maps a resource backend id to ``{client_id: {"YYYY-MM-DD": {component: usage}}}``,
        days with no usage left out or not, as for ``get_daily_usage_report_for_period``.
        Summed over the days, a key's figures are those of
        ``get_resource_key_usage_report``, and None means the same: the resource's usage
        cannot be attributed to its keys.
        """
        del resource_backend_ids
        return {}

    def get_resource_key_usage_report_for_period(
        self, resource_backend_ids: list[str], year: int, month: int
    ) -> dict[str, dict[str, dict[str, float]] | None]:
        """A closed month's usage per API key, as ``get_resource_key_usage_report`` gives it.

        The agent sends each key's figures for the previous month once more in the
        first days of a new one, so that the usage after its last report before
        midnight still counts for a total limit. A resource left out of the result --
        everything, by default -- is not reported for that month; ``{}`` is a resource
        with no usage in it, and None one whose usage cannot be attributed to keys.
        """
        del resource_backend_ids, year, month
        return {}

    def get_resource_key_daily_usage_report_for_period(
        self, resource_backend_ids: list[str], year: int, month: int
    ) -> dict[str, dict[str, dict[str, dict[str, float]]] | None]:
        """A closed month's usage per API key and UTC day (``supports_daily_usage``).

        As ``get_resource_key_daily_usage_report``, for the month given; a resource left
        out is not reported for it, as for ``get_resource_key_usage_report_for_period``.
        """
        del resource_backend_ids, year, month
        return {}

    def _get_resource_backend_id(self, resource_slug: str, prefix: str = "") -> str:
        prefix = self.backend_settings.get("allocation_prefix", "")
        return f"{prefix}{resource_slug}".lower()

    def _get_project_backend_id(self, slug: str) -> str:
        return f"{self.backend_settings.get('project_prefix', '')}{slug}"

    def _get_customer_backend_id(self, slug: str) -> str:
        return f"{self.backend_settings.get('customer_prefix', '')}{slug}"


class UnknownBackend(BaseBackend):
    """Common class for unknown backends."""

    def __init__(self, requested_backend_type: str = "") -> None:
        """Placeholder.

        ``requested_backend_type`` is the backend the offering asked for, when
        it asked for one at all. An offering with no membership backend
        configured is a supported configuration -- Waldur mints the usernames
        and there are no associations to manage -- not a misconfiguration, and
        the difference decides whether this backend may refuse to answer.
        """
        super().__init__({}, {})
        self.backend_type = UNKNOWN_BACKEND_TYPE
        self.requested_backend_type = requested_backend_type

    def ping(self, _: bool = False) -> bool:
        """Placeholder."""
        return False

    def diagnostics(self) -> bool:
        """Placeholder."""
        return True

    def list_components(self) -> list[str]:
        """Placeholder."""
        return []

    def _pre_create_resource(
        self,
        waldur_resource: WaldurResource,
        user_context: dict | None = None,
    ) -> None:
        """Placeholder."""

    def pull_resources(
        self,
        waldur_resources: list[WaldurResource],
        include_usage: bool = True,
        strict: bool = False,
    ) -> dict[str, tuple[WaldurResource, structures.BackendResourceInfo]]:
        """Placeholder that refuses to answer for a plugin that should have loaded.

        An empty report reads as "none of these resources lists any user", and
        that is what the teardown path uses to decide an account is safe to
        release. A backend the offering asked for but that did not load must not
        be able to produce that answer, so a strict caller gets an error.

        An offering that asked for no membership backend is the opposite case:
        there are no agent-managed associations, the empty report is the honest
        answer, and refusing it would strand every teardown on that offering
        forever. Nothing to pull is likewise nothing to be wrong about.
        """
        del include_usage
        if strict and waldur_resources and self.requested_backend_type:
            msg = (
                f"Unable to pull {len(waldur_resources)} resource(s): the "
                f"{self.requested_backend_type} backend of this offering did not load"
            )
            raise BackendError(msg)
        return {}

    def delete_resource(
        self,
        waldur_resource: WaldurResource,
        **kwargs: str,
    ) -> str | None:
        """Placeholder."""
        del kwargs, waldur_resource
        return None

    def create_resource(
        self,
        _: dict,
        user_context: dict | None = None,
    ) -> structures.BackendResourceInfo:
        """Placeholder."""
        del user_context
        return structures.BackendResourceInfo()

    def downscale_resource(self, resource_backend_id: str) -> bool:
        """Placeholder."""
        del resource_backend_id
        return False

    def pause_resource(self, resource_backend_id: str) -> bool:
        """Placeholder."""
        del resource_backend_id
        return False

    def restore_resource(self, resource_backend_id: str) -> bool:
        """Placeholder."""
        del resource_backend_id
        return False

    def get_resource_metadata(self, _: str) -> dict:
        """Placeholder."""
        return {}

    def add_users_to_resource(
        self, waldur_resource: WaldurResource, user_ids: set[str], **kwargs: dict
    ) -> set[str]:
        """Placeholder."""
        del kwargs, waldur_resource
        return user_ids

    def set_resource_limits(self, _: str, limits: dict[str, int]) -> str | None:
        """Placeholder."""
        del limits
        return None

    def _collect_resource_limits(self, _: WaldurResource) -> tuple[dict[str, int], dict[str, int]]:
        return {"": 0}, {"": 0}

    def _pull_backend_resource(self, _: str) -> structures.BackendResourceInfo | None:
        return None

    def _get_usage_report(self, _: list[str]) -> dict:
        return {}


#: States in which Waldur is asking the provider to tear an account down. An
#: offering user lands here when the person leaves their last project on the
#: offering (with ``offering_user_auto_deletion`` on) or when deletion is
#: requested by hand; DELETED itself is the provider's acknowledgement.
DEPARTED_OFFERING_USER_STATES: tuple[OfferingUserState, ...] = (
    OfferingUserState.REQUESTED_DELETION,
    OfferingUserState.DELETING,
    OfferingUserState.ERROR_DELETING,
)

#: States in which an offering user still holds, or is about to hold, an
#: account: everything but the deletion states and DELETED. Mirrors the list
#: Waldur itself uses to decide whether a provider-wide account is still read
#: through by anything.
LIVE_OFFERING_USER_STATES: tuple[OfferingUserState, ...] = (
    OfferingUserState.OK,
    OfferingUserState.REQUESTED,
    OfferingUserState.CREATING,
    OfferingUserState.ERROR_CREATING,
    OfferingUserState.PENDING_ACCOUNT_LINKING,
    OfferingUserState.PENDING_ADDITIONAL_VALIDATION,
)


class AbstractUsernameManagementBackend(ABC):
    """Base class for username management backends.

    Username management backends are responsible for creating and managing
    usernames for offering users. They support the new OfferingUser state model
    with enhanced error handling that can include comments and URLs for user guidance.

    When username generation encounters issues that require user action,
    backends can raise exceptions with detailed comments and optional URLs:
    - OfferingUserAccountLinkingRequiredError: When user needs to link existing account
    - OfferingUserAdditionalValidationRequiredError: When additional validation needed

    Both exceptions support an optional comment_url parameter to provide
    users with links to forms, documentation, or other resources.
    """

    #: Whether this backend mints usernames itself and therefore owns the value
    #: written back to Waldur. Backends for which Waldur is the source of truth
    #: report False; core then skips username generation (and the write-back)
    #: entirely rather than asking the backend for a name it does not own.
    #: Override as a property when one backend class serves both directions.
    is_username_authoritative: bool = True

    def __init__(
        self,
        backend_settings: dict | None = None,
        offering: Offering | None = None,
    ) -> None:
        """Initialize the username management backend.

        Args:
            backend_settings: Backend-specific configuration dict.
            offering: The offering configuration this backend is associated with.
        """
        self.backend_settings = backend_settings or {}
        self.offering = offering

    @abstractmethod
    def generate_username(self, offering_user: OfferingUser) -> str:
        """Generate username based on offering user details."""

    @abstractmethod
    def get_username(self, offering_user: OfferingUser) -> str | None:
        """Get username in local IDP if exists."""

    def get_or_create_username(self, offering_user: OfferingUser) -> str:
        """Get username from local IDP if exists, otherwise request generation."""
        logger.info(
            "Retrieving username for offering user %s (email %s) from the backend",
            offering_user.uuid,
            offering_user.user_email,
        )
        username = self.get_username(offering_user)
        if username:
            return username
        logger.info(
            "Generating username for offering user %s (email %s) in the backend",
            offering_user.uuid,
            offering_user.user_email,
        )
        return self.generate_username(offering_user)

    def sync_user_profiles(self, offering_users: list[OfferingUser]) -> None:
        """Push user profiles to external system before membership sync.

        Override in backends that need to ensure users exist on a remote
        system before membership synchronization runs. Default: no-op.
        """
        del offering_users

    def reconcile_offering(self, waldur_rest_client: AuthenticatedClient) -> None:
        """Offering-wide reconcile that does not hang off the offering-user list.

        Core calls this once per periodic cycle (the membership-sync pass, and
        the periodic reconcile of event_process mode), after
        ``sync_user_profiles``, whether or not the offering has any offering
        users -- so state that must also be cleaned up when the last account is
        gone has a place to be. Default: no-op.
        """
        del waldur_rest_client

    def reconciles_project_groups(self) -> bool:
        """Whether this backend writes the provider's project groups.

        When it does, the event-process mode subscribes the offering to
        project-group events and calls ``reconcile_project_groups`` on them, so
        a group Waldur creates or renumbers reaches the directory without
        waiting for the next periodic cycle. Default: False.
        """
        return False

    def reconcile_project_groups(self, waldur_rest_client: AuthenticatedClient) -> None:
        """Write the provider's project groups, outside the periodic cycle.

        Called on project-group events, at most once per short burst of them,
        and from the same process that runs the periodic cycle: an
        implementation must tolerate running concurrently with
        ``reconcile_offering``. Default: no-op.
        """
        del waldur_rest_client

    def deactivate_users(self, usernames: set[str]) -> None:
        """Deactivate users no longer in the offering.

        Override in backends that need to remove departed users from
        external systems. Default: no-op.
        """
        del usernames

    def release_users(
        self,
        offering_users: list[OfferingUser],
        waldur_rest_client: AuthenticatedClient,
    ) -> None:
        """Release the accounts behind offering users whose access has ended.

        Core calls this in two situations, always *after* the resource backend
        has dropped the users' associations: for the offering users whose
        usernames it just removed from a resource, and on every membership cycle
        for the offering users Waldur has moved into a deletion state
        (requested deletion, deleting, error deleting).

        Neither call means the person is gone from the *system*: they may still
        hold another project on this offering, or an account on a sibling
        offering that shares the same directory. The backend owns that decision
        and is handed the client so it can ask Waldur. Default: no-op, and core
        skips the Waldur round-trips entirely for backends that leave it so.
        """
        del offering_users, waldur_rest_client


class UnknownUsernameManagementBackend(AbstractUsernameManagementBackend):
    """Class for an unknown username management backend."""

    def __init__(self, **kwargs: object) -> None:  # noqa: ARG002
        """Initialize the unknown username management backend."""
        super().__init__()

    def generate_username(self, offering_user: OfferingUser) -> str:
        """Generate username based on offering user details."""
        del offering_user
        return ""

    def get_username(self, offering_user: OfferingUser) -> str | None:
        """Get username in local IDP if exists."""
        del offering_user
        return None
