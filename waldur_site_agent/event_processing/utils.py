"""Functions for management of event processing signals."""

from __future__ import annotations

import datetime
import json
import re
import signal
import sys
import types
from collections.abc import Callable, Generator
from contextlib import contextmanager
from http import HTTPStatus

from waldur_api_client import AuthenticatedClient
from waldur_api_client.api.marketplace_offering_users import marketplace_offering_users_list
from waldur_api_client.api.marketplace_orders import marketplace_orders_list
from waldur_api_client.errors import UnexpectedStatus
from waldur_api_client.models.observable_object_type_enum import ObservableObjectTypeEnum
from waldur_api_client.models.offering_user_state import OfferingUserState
from waldur_api_client.models.order_state import OrderState

from waldur_site_agent.backend import logger
from waldur_site_agent.backend.backends import (
    DEPARTED_OFFERING_USER_STATES,
    AbstractUsernameManagementBackend,
)
from waldur_site_agent.common import (
    WALDUR_SITE_AGENT_RECONCILIATION_PERIOD_MINUTES,
    agent_identity_management,
    resource_api_keys,
)
from waldur_site_agent.common import processors as common_processors
from waldur_site_agent.common import structures as common_structures
from waldur_site_agent.common import utils as common_utils
from waldur_site_agent.common.healthz import touch_heartbeat
from waldur_site_agent.common.utils import (
    get_backend_for_offering,
    get_client_for_offering,
)
from waldur_site_agent.event_processing import handlers
from waldur_site_agent.event_processing.event_subscription_manager import EventSubscriptionManager
from waldur_site_agent.event_processing.listener import STARTUP_CONNECT_ATTEMPTS
from waldur_site_agent.event_processing.structures import (
    StompConsumer,
    StompConsumersMap,
)

# Order reconciliation picks up orders still pending or executing this long after
# their last change: the only way orders reach an agent whose queue is not set up.
ORDER_RECONCILIATION_STUCK_MINUTES = 30

# The watchdog retries a consumer setup Waldur refuses this often, without
# restarting the agent over it.
SETUP_RETRY_MAX_MINUTES = 15

# Looking up the agent's own user only names it in a log line: not worth the
# client's default timeout, which is minutes long.
_AGENT_USER_LOOKUP_TIMEOUT_SECONDS = 10.0

_RETRIABLE_CLIENT_ERRORS = (HTTPStatus.REQUEST_TIMEOUT, HTTPStatus.TOO_MANY_REQUESTS)

# Mastermind's 409 detail: "Queue is already registered by user <owner>; ask them ..."
_QUEUE_OWNER_PATTERN = re.compile(r"registered by user (?P<owner>.+?);")

# Offering UUID -> status of the refusal last reported for it. Startup and the
# watchdog's first retry hit the same refusal within a minute: one line, not two.
_reported_queue_refusals: dict[str, int] = {}


def is_persistent_refusal(error: Exception) -> bool:
    """A 4xx a restart cannot fix (the server refuses the request as made)."""
    return (
        isinstance(error, UnexpectedStatus)
        and HTTPStatus.BAD_REQUEST <= error.status_code < HTTPStatus.INTERNAL_SERVER_ERROR
        and error.status_code not in _RETRIABLE_CLIENT_ERRORS
    )


class QueueRegistrationRefusedError(UnexpectedStatus):
    """Waldur refused the offering's event queue; ``str()`` explains it for the log.

    The explanation is built on first use, because it looks up the user the agent
    signs in as: a refusal that is not logged again costs no extra request.
    """

    def __init__(
        self,
        error: UnexpectedStatus,
        offering: common_structures.Offering,
        agent_identity: agent_identity_management.AgentIdentity,
        waldur_rest_client: AuthenticatedClient,
    ) -> None:
        """Keep the response of ``error`` and what the explanation needs."""
        super().__init__(error.status_code, error.content, error.url)
        self.offering = offering
        self.agent_identity = agent_identity
        self._waldur_rest_client = waldur_rest_client
        self._explanation: str | None = None

    @property
    def explanation(self) -> str:
        """The log line: what the refusal costs and how to fix it."""
        if self._explanation is None:
            self._explanation = describe_queue_refusal(
                self.offering,
                self.agent_identity,
                self,
                _agent_user(self._waldur_rest_client),
            )
        return self._explanation

    def __str__(self) -> str:
        """Return the explanation instead of the raw response."""
        return self.explanation


def report_queue_refusal(error: QueueRegistrationRefusedError) -> bool:
    """Log the refusal unless the same one was already reported; True if logged."""
    key = str(error.offering.uuid)
    if _reported_queue_refusals.get(key) == error.status_code:
        return False
    _reported_queue_refusals[key] = error.status_code
    logger.error("%s", error.explanation)
    return True


def _response_detail(error: UnexpectedStatus) -> str:
    """The server's ``detail``, or the start of the body when it has none."""
    text = error.content.decode(errors="ignore").strip()
    try:
        body = json.loads(text)
    except ValueError:
        return text[:300]
    if isinstance(body, dict) and isinstance(body.get("detail"), str):
        return body["detail"]
    return text[:300]


def _agent_user(waldur_rest_client: AuthenticatedClient) -> str | None:
    """Who the agent signs in as, for the log; None when Waldur cannot say quickly."""
    try:
        response = waldur_rest_client.get_httpx_client().get(
            "/api/users/me/", timeout=_AGENT_USER_LOOKUP_TIMEOUT_SECONDS
        )
        response.raise_for_status()
        user = response.json()
    except Exception as e:
        logger.debug("Could not look up the user the agent signs in as: %s", e)
        return None
    username = user.get("username") if isinstance(user, dict) else None
    if not isinstance(username, str) or not username:
        return None
    full_name = user.get("full_name")
    if isinstance(full_name, str) and full_name:
        return f"{username} ({full_name})"
    return username


def describe_queue_refusal(
    offering: common_structures.Offering,
    agent_identity: agent_identity_management.AgentIdentity,
    error: UnexpectedStatus,
    agent_user: str | None,
) -> str:
    """One log line: what a refused queue registration costs and how to fix it."""
    without_events = (
        f"Event processing is off for offering {offering.name} ({offering.uuid})"
    )
    # Reconciliation covers orders only, and only for an offering that processes them.
    fallback = (
        "; its orders are picked up only by order reconciliation, every "
        f"{WALDUR_SITE_AGENT_RECONCILIATION_PERIOD_MINUTES} min, once "
        f"{ORDER_RECONCILIATION_STUCK_MINUTES} min old"
        if offering.order_processing_backend
        else ""
    )
    retrying = (
        f" The agent retries every {SETUP_RETRY_MAX_MINUTES} min and does not restart "
        "over it."
    )
    detail = _response_detail(error)
    owner = (
        _QUEUE_OWNER_PATTERN.search(detail)
        if error.status_code == HTTPStatus.CONFLICT
        else None
    )
    if owner:
        signed_in_as = agent_user or "a different user"
        return (
            f"{without_events}: its event queue belongs to Waldur user "
            f"{owner.group('owner')}, and this agent signs in as {signed_in_as}. "
            "Waldur delivers the offering's events to that user's queue, so this "
            f"agent receives none{fallback}. To fix: run the agent with that user's "
            "token, or have a staff user delete agent identity "
            f"{agent_identity.uuid.hex} in Waldur (its queue goes with it) and restart "
            f"the agent.{retrying}"
        )
    hint = ""
    if error.status_code in (HTTPStatus.UNAUTHORIZED, HTTPStatus.FORBIDDEN):
        hint = (
            " Check that waldur_api_token belongs to a user who manages this "
            "offering's agent."
        )
    return (
        f"{without_events}: Waldur refused to register its event queue "
        f"(HTTP {error.status_code}: {detail}){fallback}.{hint}{retrying}"
    )


def _username_backend_has_hooks(offering: common_structures.Offering) -> bool:
    """Whether the offering's username backend acts on offering-user changes."""
    try:
        backend, _ = common_utils.get_username_management_backend(offering)
    except Exception:
        logger.exception(
            "Could not resolve the username management backend for %s", offering.name
        )
        return False
    backend_type = type(backend)
    return any(
        getattr(backend_type, hook) is not getattr(AbstractUsernameManagementBackend, hook)
        for hook in ("sync_user_profiles", "release_users")
    )


def _username_backend_reconciles_project_groups(offering: common_structures.Offering) -> bool:
    """Whether the offering's username backend writes the provider's project groups."""
    try:
        backend, _ = common_utils.get_username_management_backend(offering)
    except Exception:
        logger.exception(
            "Could not resolve the username management backend for %s", offering.name
        )
        return False
    return backend.reconciles_project_groups()


def _determine_observable_object_types(
    offering: common_structures.Offering,
) -> list[ObservableObjectTypeEnum]:
    """Determine which observable object types to subscribe to based on offering configuration.

    Args:
        offering: The Waldur offering configuration

    Returns:
        List of object types to create subscriptions for
    """
    object_types: list[ObservableObjectTypeEnum] = []

    if offering.order_processing_backend:
        object_types.append(ObservableObjectTypeEnum.ORDER)
        # API key commands (rotation and the per-key lifecycle) are an
        # order-processing-backend capability; the handler no-ops for backends that
        # leave supports_resource_api_keys False.
        object_types.append(ObservableObjectTypeEnum.RESOURCE_API_KEY_ROTATION)
    else:
        logger.info(
            "Order processing is disabled for offering %s, skipping start of STOMP connections",
            offering.name,
        )

    # stomp_membership_sync_enabled=None inherits stomp_enabled (True here);
    # False opts out of STOMP membership so the polling agent handles it instead.
    stomp_membership = offering.stomp_membership_sync_enabled is not False
    if offering.membership_sync_backend and stomp_membership:
        object_types.extend(
            [
                ObservableObjectTypeEnum.USER_ROLE,
                ObservableObjectTypeEnum.RESOURCE,
                ObservableObjectTypeEnum.SERVICE_ACCOUNT,
                ObservableObjectTypeEnum.COURSE_ACCOUNT,
                ObservableObjectTypeEnum.OFFERING_USER,
                ObservableObjectTypeEnum.OFFERING_RESOURCES_SYNC,
            ]
        )
    elif stomp_membership and _username_backend_has_hooks(offering):
        # No membership backend, but a username backend that keeps a directory
        # in line (LDAP, say): its accounts arrive as offering-user events, and
        # without this subscription they would only reach it on the periodic
        # reconcile.
        logger.info(
            "Membership sync is disabled for offering %s; subscribing to offering-user "
            "events for its username management backend",
            offering.name,
        )
        object_types.append(ObservableObjectTypeEnum.OFFERING_USER)
    else:
        logger.info(
            "Membership sync is disabled for offering %s, skipping start of STOMP connections",
            offering.name,
        )

    # Independent of membership sync: a directory holding project groups wants
    # to hear about a new or renumbered group whichever backend runs membership.
    if stomp_membership and _username_backend_reconciles_project_groups(offering):
        logger.info(
            "Project groups are written for offering %s; subscribing to project-group events",
            offering.name,
        )
        object_types.append(ObservableObjectTypeEnum.SERVICE_PROVIDER_PROJECT_GROUP)

    if offering.resource_import_enabled:
        object_types.append(ObservableObjectTypeEnum.IMPORTABLE_RESOURCES)
    else:
        logger.info(
            "Resource import is disabled for offering %s, skipping start of STOMP connections",
            offering.name,
        )

    # Check if periodic limits are enabled for this offering
    backend_settings = getattr(offering, "backend_settings", {})
    periodic_limits_config = backend_settings.get("periodic_limits", {})
    if periodic_limits_config.get("enabled", False):
        object_types.append(ObservableObjectTypeEnum.RESOURCE_PERIODIC_LIMITS)
        logger.info(
            "Periodic limits enabled for offering %s, subscribing to periodic limits updates",
            offering.name,
        )
    else:
        logger.debug(
            "Periodic limits disabled for offering %s, skipping periodic limits subscriptions",
            offering.name,
        )

    return object_types


def _register_agent_identity(
    offering: common_structures.Offering,
    waldur_rest_client: AuthenticatedClient,
) -> (
    tuple[agent_identity_management.AgentIdentity, agent_identity_management.AgentIdentityManager]
    | None
):
    """Register or retrieve agent identity for the offering.

    Args:
        offering: The Waldur offering configuration
        waldur_rest_client: Authenticated REST client for Waldur API

    Returns:
        (AgentIdentity, AgentIdentityManager) if successful, None if registration failed
    """
    agent_identity_manager = agent_identity_management.AgentIdentityManager(
        offering, waldur_rest_client
    )
    identity_name = f"agent-{offering.uuid}"
    try:
        identity = agent_identity_manager.register_identity(identity_name)
        return (identity, agent_identity_manager)
    except Exception as e:
        logger.exception("Failed to register identity for the offering %s: %s", offering.name, e)
        return None


def _register_queue(
    agent_identity_manager: agent_identity_management.AgentIdentityManager,
    agent_identity: agent_identity_management.AgentIdentity,
    object_types: list[ObservableObjectTypeEnum],
) -> common_structures.UnifiedQueue:
    """Register the queue; without project-group events if the server refuses them.

    A Mastermind older than the agent rejects an object type it does not know,
    and losing the whole queue over it would stop orders and membership events
    too. Project groups then reach the directory on the periodic pass only.
    """
    try:
        return agent_identity_manager.register_queue(agent_identity, object_types)
    except UnexpectedStatus as exc:
        # Only a validation error says the server does not know the type; a
        # timeout or a 5xx must not cost the agent these events until restart.
        optional = ObservableObjectTypeEnum.SERVICE_PROVIDER_PROJECT_GROUP
        if exc.status_code != HTTPStatus.BAD_REQUEST or optional not in object_types:
            raise
        logger.warning(
            "Queue registration with project-group events failed; retrying without them "
            "(the server may predate them)",
            exc_info=True,
        )
        return agent_identity_manager.register_queue(
            agent_identity, [t for t in object_types if t is not optional]
        )


def _open_unified_consumer(
    offering: common_structures.Offering,
    agent_identity: agent_identity_management.AgentIdentity,
    agent_identity_manager: agent_identity_management.AgentIdentityManager,
    waldur_user_agent: str,
    object_types: list[ObservableObjectTypeEnum],
    global_proxy: str = "",
    expose_backend_error_details: bool = True,
    on_message_callback: Callable | None = None,
    connect_max_retries: int = STARTUP_CONNECT_ATTEMPTS,
) -> StompConsumer:
    """Register the unified queue and open its STOMP connection.

    Raises on a queue-registration error: QueueRegistrationRefusedError, which
    explains itself, when Waldur refuses the queue for good. A broker that cannot
    be reached within ``connect_max_retries`` does not fail the call: the consumer
    is returned disconnected, so its listener and the event-mode watchdog only
    need to reconnect it rather than register again.
    """
    try:
        unified_queue = _register_queue(agent_identity_manager, agent_identity, object_types)
    except UnexpectedStatus as error:
        if not is_persistent_refusal(error):
            raise
        raise QueueRegistrationRefusedError(
            error, offering, agent_identity, agent_identity_manager.waldur_rest_client
        ) from error
    # A refusal that clears and comes back is reported again.
    _reported_queue_refusals.pop(str(offering.uuid), None)

    def register_queue_again() -> common_structures.UnifiedQueue:
        # Returned so the listener can pick up a new RabbitMQ user Waldur may issue.
        return _register_queue(agent_identity_manager, agent_identity, object_types)

    event_subscription_manager = EventSubscriptionManager(
        offering,
        None,
        on_message_callback,
        waldur_user_agent,
        global_proxy,
        expose_backend_error_details=expose_backend_error_details,
    )
    connection = event_subscription_manager.setup_stomp_connection(
        unified_queue,
        offering.stomp_ws_host,
        offering.stomp_ws_port,
        offering.stomp_ws_path,
        on_queue_missing=register_queue_again,
    )
    connected = event_subscription_manager.start_stomp_connection(
        unified_queue, connection, max_retries=connect_max_retries
    )
    if not connected:
        logger.error(
            "STOMP broker unreachable for offering %s (%s), queue %s; will keep retrying",
            offering.name,
            offering.uuid,
            unified_queue.queue_name,
        )
    return (connection, unified_queue, offering)


def _setup_unified_stomp_connection(
    offering: common_structures.Offering,
    agent_identity: agent_identity_management.AgentIdentity,
    agent_identity_manager: agent_identity_management.AgentIdentityManager,
    waldur_user_agent: str,
    object_types: list[ObservableObjectTypeEnum],
    global_proxy: str = "",
    expose_backend_error_details: bool = True,
    on_message_callback: Callable | None = None,
    connect_max_retries: int = STARTUP_CONNECT_ATTEMPTS,
) -> StompConsumer | None:
    """Register the single unified consumer queue and open ONE STOMP connection.

    One register_queue call binds all requested object types to a single
    ``consumer_{uuid}`` queue, and one STOMP connection drains it with
    payload-based routing (see route_message).

    Args:
        offering: The Waldur offering configuration.
        agent_identity: The registered agent identity.
        agent_identity_manager: Manager for agent identity operations.
        waldur_user_agent: User agent string.
        object_types: Observable object types the queue should receive.
        global_proxy: Optional proxy configuration.
        expose_backend_error_details: Whether to forward raw exception details.
        on_message_callback: Optional custom router (used by the federation target
            path to dispatch the unified queue to per-type target handlers).
            Defaults to the standard payload router.
        connect_max_retries: Connect attempts before handing the (still
            disconnected) connection to the reconnect logic.

    Returns:
        (connection, unified_queue, offering) once the queue is registered, even if
        the broker could not be reached yet; None if registration failed.
    """
    try:
        return _open_unified_consumer(
            offering,
            agent_identity,
            agent_identity_manager,
            waldur_user_agent,
            object_types,
            global_proxy,
            expose_backend_error_details=expose_backend_error_details,
            on_message_callback=on_message_callback,
            connect_max_retries=connect_max_retries,
        )
    except QueueRegistrationRefusedError as e:
        # Explained in full, and nothing failed inside the agent: no traceback.
        report_queue_refusal(e)
        return None
    except Exception as e:
        logger.exception(
            "Unable to register unified event queue for offering %s: %s",
            offering.name,
            e,
        )
        return None


def open_offering_consumer(
    waldur_offering: common_structures.Offering,
    waldur_user_agent: str,
    global_proxy: str = "",
    expose_backend_error_details: bool = True,
    object_types: list[ObservableObjectTypeEnum] | None = None,
    connect_max_retries: int = STARTUP_CONNECT_ATTEMPTS,
) -> StompConsumer | None:
    """Set up the offering's own consumer, raising on identity or queue registration errors.

    Used by the event-mode watchdog, which needs the error to tell a refusal a
    restart cannot fix (4xx) from a transient one. Returns None when the offering
    has nothing to subscribe to.
    """
    if object_types is None:
        object_types = _determine_observable_object_types(waldur_offering)
    if not object_types:
        return None
    waldur_rest_client = get_client_for_offering(waldur_offering, waldur_user_agent, global_proxy)
    agent_identity_manager = agent_identity_management.AgentIdentityManager(
        waldur_offering, waldur_rest_client
    )
    agent_identity = agent_identity_manager.register_identity(f"agent-{waldur_offering.uuid}")
    return _open_unified_consumer(
        waldur_offering,
        agent_identity,
        agent_identity_manager,
        waldur_user_agent,
        object_types,
        global_proxy,
        expose_backend_error_details=expose_backend_error_details,
        connect_max_retries=connect_max_retries,
    )


def offering_expects_target_consumers(waldur_offering: common_structures.Offering) -> bool:
    """Whether the offering's order backend subscribes to events on a target system."""
    if not waldur_offering.order_processing_backend:
        return False
    backend, _ = get_backend_for_offering(waldur_offering, "order_processing_backend")
    return bool(backend.expects_target_event_subscriptions())


def setup_offering_target_consumers(
    waldur_offering: common_structures.Offering,
    waldur_user_agent: str,
    global_proxy: str = "",
) -> list[StompConsumer]:
    """Set up subscriptions on target systems (e.g. Waldur B for federation).

    BaseBackend.setup_target_event_subscriptions returns [] by default.
    """
    if not waldur_offering.order_processing_backend:
        return []
    try:
        backend, _ = get_backend_for_offering(waldur_offering, "order_processing_backend")
        return list(
            backend.setup_target_event_subscriptions(
                waldur_offering, waldur_user_agent, global_proxy
            )
        )
    except Exception:
        logger.exception(
            "Failed to set up target event subscriptions for %s",
            waldur_offering.name,
        )
        return []


def setup_stomp_offering_subscriptions(
    waldur_offering: common_structures.Offering,
    waldur_user_agent: str,
    global_proxy: str = "",
    expose_backend_error_details: bool = True,
) -> list[StompConsumer]:
    """Set up STOMP subscriptions for the specified offering.

    Every connect is bounded, so a down broker never keeps the agent from reaching
    its main loop; consumers that could not connect are returned anyway and
    reconnected later.
    """
    stomp_connections: list[StompConsumer] = []

    # Determine which object types to subscribe to
    object_types = _determine_observable_object_types(waldur_offering)
    if not object_types:
        # No event-driven features enabled: nothing to subscribe to. Do NOT
        # register a queue with an empty type list — the backend reads an empty
        # list as "all types", which is not what an idle offering wants.
        logger.info(
            "No observable object types for offering %s; skipping STOMP setup",
            waldur_offering.name,
        )
        return stomp_connections

    waldur_rest_client = get_client_for_offering(waldur_offering, waldur_user_agent, global_proxy)

    # Register agent identity
    result = _register_agent_identity(waldur_offering, waldur_rest_client)
    if result is not None:
        agent_identity, agent_identity_manager = result
        # One unified queue + one STOMP connection for ALL object types.
        consumer = _setup_unified_stomp_connection(
            waldur_offering,
            agent_identity,
            agent_identity_manager,
            waldur_user_agent,
            object_types,
            global_proxy,
            expose_backend_error_details=expose_backend_error_details,
        )
        if consumer is not None:
            stomp_connections.append(consumer)

    # Target event subscriptions are independent of the offering's own queue
    # (e.g. Waldur federation subscribes to ORDER events on Waldur B).
    stomp_connections.extend(
        setup_offering_target_consumers(waldur_offering, waldur_user_agent, global_proxy)
    )
    return stomp_connections


def start_stomp_consumers(
    waldur_offerings: list[common_structures.Offering],
    waldur_user_agent: str,
    global_proxy: str = "",
    expose_backend_error_details: bool = True,
) -> StompConsumersMap:
    """Start multiple STOMP consumers."""
    stomp_consumers_map: StompConsumersMap = {}
    for waldur_offering in waldur_offerings:
        if not waldur_offering.stomp_enabled:
            logger.info("STOMP feature is disabled for the offering")
            continue

        logger.info("Starting STOMP consumers for offering %s", waldur_offering.name)
        stomp_connections = setup_stomp_offering_subscriptions(
            waldur_offering,
            waldur_user_agent,
            global_proxy,
            expose_backend_error_details=expose_backend_error_details,
        )
        if stomp_connections:
            stomp_consumers_map[(waldur_offering.name, waldur_offering.uuid)] = stomp_connections

    return stomp_consumers_map


def stop_stomp_consumers(
    stomp_consumers_map: StompConsumersMap,
) -> None:
    """Stop STOMP consumers."""
    for (offering_name, offering_uuid), consumers in stomp_consumers_map.items():
        logger.info("Stopping STOMP connections for %s (%s)", offering_name, offering_uuid)
        for (
            connection,
            unified_queue,
            offering,
        ) in consumers:
            try:
                event_subscription_manager = EventSubscriptionManager(
                    offering,
                )
                logger.info(
                    "Stopping unified STOMP connection for %s (%s), queue: %s",
                    offering_name,
                    offering_uuid,
                    unified_queue.queue_name,
                )
                event_subscription_manager.stop_stomp_connection(connection)
            except Exception as exc:
                logger.exception("Unable to stop the connection, reason: %s", exc)


@contextmanager
def signal_handling(
    stomp_consumers_map: StompConsumersMap,
) -> Generator[None, None, None]:
    """Context manager for handling signals gracefully."""

    def signal_handler(signum: int, _: types.FrameType | None) -> None:
        signal_name = signal.Signals(signum).name
        logger.info("Received %s signal. Shutting down gracefully...", signal_name)
        stop_stomp_consumers(stomp_consumers_map)
        sys.exit(0)

    # Register signal handlers
    signals = (
        signal.SIGTERM,
        signal.SIGINT,
        signal.SIGTSTP,
        signal.SIGQUIT,
    )
    original_handlers = {}

    try:
        logger.info("Setting up signal handlers")
        # Save original handlers and set new ones
        for sig in signals:
            original_handlers[sig] = signal.signal(sig, signal_handler)
        logger.info("Signal handlers set")
        yield
    finally:
        # Restore original handlers
        for sig, handler in original_handlers.items():
            signal.signal(sig, handler)


def run_initial_offering_processing(
    waldur_offerings: list[common_structures.Offering],
    user_agent: str = "",
    expose_backend_error_details: bool = True,
) -> None:
    """Runs processing of offerings with event-based processing enabled."""
    logger.info("Processing offerings with STOMP feature enabled")
    for offering in waldur_offerings:
        try:
            if offering.stomp_enabled:
                process_offering(
                    offering, user_agent, expose_backend_error_details=expose_backend_error_details
                )
        except Exception as e:
            logger.exception("Error occurred during initial offering process: %s", e)


def process_offering(
    offering: common_structures.Offering,
    user_agent: str = "",
    expose_backend_error_details: bool = True,
) -> None:
    """Processes the specified offering."""
    logger.info("Processing offering %s (%s)", offering.name, offering.uuid)

    waldur_rest_client = get_client_for_offering(offering, user_agent)
    agent_service = agent_identity_management.ensure_agent_telemetry(
        offering,
        waldur_rest_client,
        common_structures.AgentMode.EVENT_PROCESS.value,
        service_name="initial-offering-process",
    )

    if offering.order_processing_backend:
        order_processor = common_processors.OfferingOrderProcessor(
            offering,
            waldur_rest_client,
            expose_backend_error_details=expose_backend_error_details,
        )
        order_processor.register(agent_service)
        logger.info("Running offering order process")
        order_processor.process_offering()
    else:
        logger.info("Order processing is disabled for this offering, skipping it")

    if offering.membership_sync_backend and offering.stomp_membership_sync_enabled is not False:
        membership_processor = common_processors.OfferingMembershipProcessor(
            offering,
            waldur_rest_client,
            expose_backend_error_details=expose_backend_error_details,
        )
        membership_processor.register(agent_service)
        logger.info("Running offering membership process")
        membership_processor.process_offering()
    else:
        logger.info("Membership sync is disabled for this offering, skipping it")


def run_periodic_username_reconciliation(
    waldur_offerings: list[common_structures.Offering], user_agent: str = ""
) -> None:
    """Reconcile offering user usernames for STOMP-enabled offerings.

    Catches any username updates from Waldur B that may have been missed
    due to transient STOMP disconnections or message loss.
    Only runs sync_offering_user_usernames — not a full membership sync.
    """
    for offering in waldur_offerings:
        touch_heartbeat()
        if not offering.username_reconciliation_enabled:
            continue
        try:
            waldur_rest_client = get_client_for_offering(offering, user_agent)
            resource_backend, _ = get_backend_for_offering(offering, "membership_sync_backend")
            updated = resource_backend.sync_offering_user_usernames(
                offering.uuid, waldur_rest_client
            )
            if updated:
                logger.info(
                    "Reconciliation: usernames updated for offering %s",
                    offering.name,
                )
        except Exception:
            logger.exception("Reconciliation failed for offering %s", offering.name)


def run_periodic_offering_user_reconciliation(
    waldur_offerings: list[common_structures.Offering], user_agent: str = ""
) -> None:
    """Retry username generation for offering users stuck in intermediate states.

    In event_process mode, offering user username generation only runs at
    startup (run_initial_offering_processing). If generation fails after
    startup (e.g., triggered by a STOMP event), the user gets stuck in
    CREATING, ERROR_CREATING, or PENDING_* with no periodic retry.

    This function fetches offering users in those stuck states and runs
    update_offering_users() to retry username generation.
    """
    for offering in waldur_offerings:
        touch_heartbeat()
        if not offering.membership_sync_backend:
            # No usernames to mint here, but the username backend's own
            # reconcile and the deletion sweep still apply.
            _run_username_backend_reconciliation(offering, user_agent)
            continue
        try:
            waldur_rest_client = get_client_for_offering(offering, user_agent)

            stuck_users = marketplace_offering_users_list.sync_all(
                client=waldur_rest_client,
                offering_uuid=[offering.api_uuid],
                state=[
                    OfferingUserState.REQUESTED,
                    OfferingUserState.CREATING,
                    OfferingUserState.ERROR_CREATING,
                    OfferingUserState.PENDING_ACCOUNT_LINKING,
                    OfferingUserState.PENDING_ADDITIONAL_VALIDATION,
                ],
                is_restricted=False,
            )

            # No early exit when nothing is stuck: the username backend's own
            # reconcile below is the periodic pass that keeps the directory in
            # line, and it must run on a quiet cycle too.
            if stuck_users:
                logger.info(
                    "Offering user reconciliation: found %d stuck user(s) for %s",
                    len(stuck_users),
                    offering.name,
                )
                updated = common_utils.update_offering_users(
                    offering, waldur_rest_client, stuck_users
                )
                if updated:
                    logger.info(
                        "Offering user reconciliation: usernames updated for %s",
                        offering.name,
                    )
        except Exception:
            logger.exception("Offering user reconciliation failed for %s", offering.name)

        _run_username_backend_reconciliation(offering, user_agent)


def _run_username_backend_reconciliation(
    offering: common_structures.Offering, user_agent: str = ""
) -> None:
    """Hand the offering's full user list to the username backend's reconcile hook.

    The loop above only looks at accounts stuck in a pre-OK state, because that is
    all username *generation* can help with. A backend for which Waldur is the
    source of truth has the opposite problem: its work is on the accounts already
    in OK, and it needs to notice a directory entry that was deleted or edited out
    of band. Nothing else covers that on a STOMP offering — polling membership sync
    skips them entirely.

    The same pass hands the accounts Waldur has flagged for deletion to the
    backend's release hook: on a STOMP offering the role-change event usually
    arrives before Waldur's deletion request does, so the removal-time hook in
    the membership processor sees an account that still looks live and leaves
    it. This sweep is what eventually lets it go.

    It runs on every periodic cycle for every offering, membership backend or
    not. The live-account listing is fetched only for a backend that syncs
    profiles; the departed listing and its teardown always run, because
    associations and the acknowledgement to Waldur need no username backend.
    So on an offering with a membership backend (SLURM, say) this sweep also
    runs every period, and on its first run after an upgrade it tears down
    every deletion Waldur has queued up while it did not -- its log line says
    how many.
    """
    try:
        backend, _ = common_utils.get_username_management_backend(offering)
    except Exception:
        logger.exception(
            "Could not resolve the username management backend for %s", offering.name
        )
        return

    syncs_profiles = (
        type(backend).sync_user_profiles
        is not AbstractUsernameManagementBackend.sync_user_profiles
    )
    reconciles_offering = (
        type(backend).reconcile_offering
        is not AbstractUsernameManagementBackend.reconcile_offering
    )

    try:
        waldur_rest_client = get_client_for_offering(offering, user_agent)
        if syncs_profiles:
            # No `field=` filter: the reconciler needs the POSIX attributes.
            offering_users = marketplace_offering_users_list.sync_all(
                client=waldur_rest_client,
                offering_uuid=[offering.api_uuid],
                is_restricted=False,
            )
            if offering_users:
                backend.sync_user_profiles(offering_users)
        if reconciles_offering:
            # Its own guard: a failure here must not hold back the teardown.
            try:
                backend.reconcile_offering(waldur_rest_client)
            except Exception:
                logger.exception("Offering reconcile failed for %s", offering.name)
        # The teardown runs for every offering: associations and the
        # acknowledgement need no username backend at all. Its own query, by
        # state and without the restricted filter above: a restricted user whose
        # deletion was requested while the agent was disconnected must still go.
        departed = marketplace_offering_users_list.sync_all(
            client=waldur_rest_client,
            offering_uuid=[offering.api_uuid],
            state=list(DEPARTED_OFFERING_USER_STATES),
            field=common_utils.RELEASE_OFFERING_USER_FIELDS,
        )
        if departed:
            logger.info(
                "Departure sweep for %s: %d offering user(s) in a deletion state",
                offering.name,
                len(departed),
            )
        handlers.process_offering_user_deletions(offering, waldur_rest_client, departed)
    except Exception:
        logger.exception(
            "Username backend reconciliation failed for offering %s", offering.name
        )


def run_periodic_order_reconciliation(
    waldur_offerings: list[common_structures.Offering],
    user_agent: str = "",
    stuck_threshold_minutes: int = ORDER_RECONCILIATION_STUCK_MINUTES,
) -> None:
    """Re-process orders stuck in EXECUTING or PENDING_PROVIDER.

    Only picks up orders whose ``modified`` timestamp is older than
    ``stuck_threshold_minutes`` (default 30). This avoids interfering
    with orders that are being actively processed by STOMP handlers.

    Only runs for offerings with STOMP enabled and order_processing_backend
    configured. A polled offering belongs to order-process, which handles its
    pending orders every cycle; replaying them here would race it.
    """
    cutoff = datetime.datetime.now(tz=datetime.timezone.utc) - datetime.timedelta(
        minutes=stuck_threshold_minutes
    )

    for offering in waldur_offerings:
        touch_heartbeat()
        if not offering.stomp_enabled or not offering.order_processing_backend:
            continue
        try:
            waldur_rest_client = get_client_for_offering(offering, user_agent)

            stuck_orders = marketplace_orders_list.sync_all(
                client=waldur_rest_client,
                offering_uuid=offering.api_uuid,
                state=[OrderState.PENDING_PROVIDER, OrderState.EXECUTING],
                modified_before=cutoff,
            )

            if not stuck_orders:
                continue

            logger.info(
                "Order reconciliation: found %d stuck order(s) for %s (modified before %s)",
                len(stuck_orders),
                offering.name,
                cutoff.isoformat(),
            )

            order_processor = common_processors.OfferingOrderProcessor(offering, waldur_rest_client)
            for order in stuck_orders:
                touch_heartbeat()
                try:
                    order_processor.process_order_with_retries(order)
                except Exception as e:
                    order_processor.log_order_processing_error(order, e)
        except Exception:
            logger.exception("Order reconciliation failed for offering %s", offering.name)


def run_periodic_api_key_reconciliation(
    waldur_offerings: list[common_structures.Offering],
    user_agent: str = "",
    stuck_threshold_minutes: int = 30,
    expose_backend_error_details: bool = True,
) -> None:
    """Re-issue API key commands whose reply to Waldur never arrived.

    A key command is a fire-and-forget STOMP message. If the agent is down when it
    goes out, or the handler dies mid-way, the key stays in flight — Creating,
    Updating or Deleting: the portal shows a spinner that never resolves, and the
    consumer cannot retry because Waldur refuses a second command on a key that has
    one pending.

    The sweep replays the command the key is waiting on, named by its
    ``pending_action``. Replaying a rotation over a lost pause would install a new
    secret that Waldur then refuses, and resume a key the portal asked to stop.
    Every command converges when run again: a rotation applies a fresh value and
    reports it, and pause, resume and delete succeed on a key already in the state
    they ask for. Deleted keys are settled, so the sweep never sees one and never
    brings one back.

    Only picks up keys older than ``stuck_threshold_minutes`` (default 30) so a
    command still in flight is left alone, and only for STOMP offerings whose
    backend manages resource API keys. A polled offering's key commands belong to
    order-process; replaying them here would race it, and a key acknowledgement
    does not name the command it answers.

    ``expose_backend_error_details`` is threaded through because this sweep acts on
    the same keys the STOMP handler does. Left on the default, an agent that opted
    out of raw backend errors still got them by this route.
    """
    cutoff = datetime.datetime.now(tz=datetime.timezone.utc) - datetime.timedelta(
        minutes=stuck_threshold_minutes
    )

    for offering in waldur_offerings:
        touch_heartbeat()
        if not offering.stomp_enabled or not offering.order_processing_backend:
            continue
        try:
            backend, _ = get_backend_for_offering(offering, "order_processing_backend")
            if not getattr(backend, "supports_resource_api_keys", False):
                continue
            resource_api_keys.process_pending_api_key_commands(
                get_client_for_offering(offering, user_agent),
                backend,
                offering,
                cutoff,
                expose_backend_error_details=expose_backend_error_details,
            )
        except Exception:
            logger.exception("API key reconciliation failed for offering %s", offering.name)


def run_periodic_project_hierarchy_sync(
    waldur_offerings: list[common_structures.Offering], user_agent: str = ""
) -> None:
    """Check and correct backend account hierarchy for resources in STOMP offerings.

    In event_process mode the periodic membership sync is skipped, so
    sync_resource_project only runs at startup and on incoming RESOURCE events.
    Waldur does not emit a RESOURCE event when a project moves to a different
    customer, meaning the backend account parent stays stale indefinitely.
    This function provides the periodic catch-up.

    Only runs for offerings with membership_sync_backend configured.
    """
    for offering in waldur_offerings:
        touch_heartbeat()
        if not offering.membership_sync_backend:
            continue
        try:
            waldur_rest_client = get_client_for_offering(offering, user_agent)
            resource_backend, resource_backend_version = get_backend_for_offering(
                offering, "membership_sync_backend"
            )
            processor = common_processors.OfferingMembershipProcessor(
                offering,
                waldur_rest_client,
                resource_backend=resource_backend,
                resource_backend_version=resource_backend_version,
            )
            processor.sync_all_resource_projects()
        except Exception:
            logger.exception("Project hierarchy sync failed for offering %s", offering.name)


def run_periodic_resource_status_reconciliation(
    waldur_offerings: list[common_structures.Offering], user_agent: str = ""
) -> None:
    """Re-apply paused/downscaled/restored status for every resource of STOMP offerings.

    A resource flag change reaches event mode only as a message, published once
    when the flag changes. If that message is lost or its handler fails, nothing
    repeats it; this pass applies the current status so the backend catches up
    within one interval.

    Only runs for offerings with STOMP enabled and membership_sync_backend set, and
    not for those with stomp_membership_sync_enabled=false: their membership and
    status are owned by the polling agent.
    """
    for offering in waldur_offerings:
        touch_heartbeat()
        if (
            not offering.stomp_enabled
            or not offering.membership_sync_backend
            or offering.stomp_membership_sync_enabled is False
        ):
            continue
        try:
            waldur_rest_client = get_client_for_offering(offering, user_agent)
            resource_backend, resource_backend_version = get_backend_for_offering(
                offering, "membership_sync_backend"
            )
            processor = common_processors.OfferingMembershipProcessor(
                offering,
                waldur_rest_client,
                resource_backend=resource_backend,
                resource_backend_version=resource_backend_version,
            )
            processor.reconcile_resource_statuses()
        except Exception:
            logger.exception(
                "Resource status reconciliation failed for offering %s", offering.name
            )


def send_agent_health_checks(offerings: list[common_structures.Offering], user_agent: str) -> None:
    """Sends agent health checks for the specified offerings."""
    for offering in offerings:
        try:
            waldur_rest_client = get_client_for_offering(offering, user_agent)
            if offering.order_processing_backend:
                # Building the processor also proves the resource backend loads.
                common_processors.OfferingOrderProcessor(offering, waldur_rest_client)
            # An offering without a resource backend (a username backend such as
            # LDAP on its own) has nothing for the processor to build; the API
            # round-trip is the health signal Waldur records either way.
            marketplace_orders_list.sync(client=waldur_rest_client, offering_uuid=offering.api_uuid)
        except Exception as e:
            logger.error(
                "Failed to send agent health check for the offering %s: %s", offering.name, e
            )
