"""Shared utility functions for Waldur Site Agent modules.

This module provides common functionality used across different agent components:
- Configuration loading and parsing from CLI arguments and YAML files
- Waldur API client creation and authentication
- Backend discovery and initialization via entry points
- Component loading and synchronization with Waldur offerings
- Diagnostic and utility functions for system health checks
- Error handling utilities for resource management

The module handles the initialization of the agent's core configuration
and provides the plugin discovery mechanism that allows backends to be
automatically detected and loaded via Python entry points.
"""

import argparse
import threading
import time
import traceback
from http import HTTPStatus
from importlib.metadata import entry_points, version
from pathlib import Path
from typing import TextIO, cast
from uuid import UUID

import httpx
import yaml
from httpx import TimeoutException
from waldur_api_client import AuthenticatedClient
from waldur_api_client.api.marketplace_offering_users import (
    marketplace_offering_users_begin_creating,
    marketplace_offering_users_list,
    marketplace_offering_users_partial_update,
    marketplace_offering_users_set_deleted,
    marketplace_offering_users_set_deleting,
    marketplace_offering_users_set_error_creating,
    marketplace_offering_users_set_error_deleting,
    marketplace_offering_users_set_pending_account_linking,
    marketplace_offering_users_set_pending_additional_validation,
    marketplace_offering_users_set_validation_complete,
)
from waldur_api_client.api.marketplace_orders import marketplace_orders_list
from waldur_api_client.api.marketplace_provider_offerings import (
    marketplace_provider_offerings_create_offering_component,
    marketplace_provider_offerings_retrieve,
    marketplace_provider_offerings_update_offering_component,
)
from waldur_api_client.api.marketplace_provider_resources import (
    marketplace_provider_resources_list,
    marketplace_provider_resources_set_as_erred,
    marketplace_provider_resources_set_limits,
)
from waldur_api_client.api.marketplace_resource_api_keys import (
    marketplace_resource_api_keys_list,
    marketplace_resource_api_keys_report_created,
    marketplace_resource_api_keys_set_erred,
    marketplace_resource_api_keys_set_key,
)
from waldur_api_client.api.users import users_me_retrieve
from waldur_api_client.api.version import version_retrieve
from waldur_api_client.errors import UnexpectedStatus
from waldur_api_client.models import (
    BlankEnum,
    OfferingUserFieldEnum,
    OrderDetailsFieldEnum,
    OrderState,
    ProviderOfferingDetailsFieldEnum,
    ResourceSetLimitsRequest,
    ResourceSetStateErredRequest,
    ResourceState,
)
from waldur_api_client.models.billing_type_enum import BillingTypeEnum
from waldur_api_client.models.limit_period_enum import LimitPeriodEnum
from waldur_api_client.models.offering_component import OfferingComponent
from waldur_api_client.models.offering_component_request import OfferingComponentRequest
from waldur_api_client.models.offering_user import OfferingUser
from waldur_api_client.models.offering_user_state import OfferingUserState
from waldur_api_client.models.offering_user_state_transition_request import (
    OfferingUserStateTransitionRequest,
)
from waldur_api_client.models.patched_offering_user_request import PatchedOfferingUserRequest
from waldur_api_client.models.resource import Resource as WaldurResource
from waldur_api_client.models.resource_api_key_report_created_request import (
    ResourceApiKeyReportCreatedRequest,
)
from waldur_api_client.models.resource_api_key_set_erred_request import (
    ResourceApiKeySetErredRequest,
)
from waldur_api_client.models.resource_api_key_set_key_request import (
    ResourceApiKeySetKeyRequest,
)
from waldur_api_client.models.resource_set_limits_request_limits import (
    ResourceSetLimitsRequestLimits,
)
from waldur_api_client.models.update_offering_component_request import (
    UpdateOfferingComponentRequest,
)
from waldur_api_client.models.user_me import UserMe
from waldur_api_client.models.username_generation_policy_enum import UsernameGenerationPolicyEnum
from waldur_api_client.types import UNSET, Response, Unset

from waldur_site_agent.backend import (
    DEFAULT_RESOURCE_KEY_COUNT,
    configure_logger,
    get_log_buffer_manager,
    get_log_shipping_manager,
    logger,
    setup_log_buffering,
)
from waldur_site_agent.backend import exceptions as backend_exceptions
from waldur_site_agent.backend.backends import (
    DEPARTED_OFFERING_USER_STATES,
    AbstractUsernameManagementBackend,
    BaseBackend,
    UnknownBackend,
    UnknownUsernameManagementBackend,
)
from waldur_site_agent.backend.exceptions import BackendError
from waldur_site_agent.common import (
    WALDUR_SITE_AGENT_VERSION,
    configuration_source,
    static_token_prefix,
    structures,
)
from waldur_site_agent.common.api_values import present
from waldur_site_agent.common.log_shipper import LogShipper

BACKENDS: dict[str, tuple[type[BaseBackend], str, str]] = {
    entry_point.name: (
        entry_point.load(),
        entry_point.dist.name if entry_point.dist else entry_point.name,
        version(entry_point.dist.name) if entry_point.dist else "unknown",
    )
    for entry_point in entry_points(group="waldur_site_agent.backends")
}

USERNAME_BACKENDS: dict[str, tuple[type[AbstractUsernameManagementBackend], str, str]] = {
    entry_point.name: (
        entry_point.load(),
        entry_point.dist.name if entry_point.dist else entry_point.name,
        version(entry_point.dist.name) if entry_point.dist else "unknown",
    )
    for entry_point in entry_points(group="waldur_site_agent.username_management_backends")
}

backend_packages = [
    {"package": package_distro, "entry_point": package_name, "version": package_version}
    for package_name, (_, package_distro, package_version) in BACKENDS.items()
]
username_backend_packages = [
    {"package": package_distro, "entry_point": package_name, "version": package_version}
    for package_name, (_, package_distro, package_version) in USERNAME_BACKENDS.items()
]
waldur_api_client_info = [
    {
        "package": "waldur-api-client",
        "entry_point": "waldur-api-client",
        "version": version("waldur-api-client"),
    }
]

# A package that registers several backends has one entry point each: report
# it once.
DEPENDENCIES = list(
    {
        (dependency["package"], dependency["version"]): dependency
        for dependency in backend_packages + username_backend_packages + waldur_api_client_info
    }.values()
)


def log_versions(configuration: structures.WaldurAgentConfiguration) -> None:
    """Log agent version, dependency versions, and Waldur Mastermind versions.

    For each offering, queries the Waldur version endpoint. If the offering
    uses the waldur backend, also queries the remote Waldur B version.

    Args:
        configuration: Agent configuration with offerings
    """
    dep_versions = ", ".join(f"{dep['package']}={dep['version']}" for dep in DEPENDENCIES)
    logger.info("Dependency versions: %s", dep_versions)

    for offering in configuration.waldur_offerings:
        try:
            client = get_client_for_offering(
                offering,
                configuration.waldur_user_agent,
                configuration.global_proxy,
            )
            version_info = version_retrieve.sync(client=client)
            logger.info(
                'Offering "%s": Waldur Mastermind version %s',
                offering.name,
                version_info.version,
            )
        except Exception:
            logger.warning(
                'Offering "%s": unable to fetch Waldur Mastermind version',
                offering.name,
            )

        if offering.backend_type == "waldur":
            target_api_url = offering.backend_settings.get("target_api_url", "")
            target_api_token = offering.backend_settings.get("target_api_token", "")
            if target_api_url and target_api_token:
                try:
                    target_client = get_client(target_api_url, target_api_token)
                    target_version_info = version_retrieve.sync(client=target_client)
                    logger.info(
                        'Offering "%s": Remote Waldur B version %s',
                        offering.name,
                        target_version_info.version,
                    )
                except Exception:
                    logger.debug(
                        'Offering "%s": unable to fetch remote Waldur B version',
                        offering.name,
                    )


# Long-running agent calls (paginated listings, bulk syncs) need a generous
# timeout. Short-lived callers such as the readiness probe pass their own.
DEFAULT_CLIENT_TIMEOUT = 600
DEFAULT_OIDC_TIMEOUT = 30


def get_client(
    api_url: str,
    access_token: str,
    agent_header: str | None = None,
    verify_ssl: bool = True,
    proxy: str | None = None,
    token_prefix: str | None = None,
    timeout: float = DEFAULT_CLIENT_TIMEOUT,
    auth: httpx.Auth | None = None,
) -> AuthenticatedClient:
    """Create an authenticated Waldur API client.

    Args:
        api_url: Base URL for the Waldur API (e.g., 'https://waldur.example.com/api/')
        access_token: Authentication token for API access
        agent_header: Optional User-Agent string for HTTP requests
        verify_ssl: Whether or not to verify SSL certificates
        proxy: Optional proxy URL (e.g., 'socks5://localhost:12345')
        token_prefix: Authorization header prefix ('Token' for API tokens, 'Bearer' for JWTs and
            personal access tokens); derived from access_token when omitted
        timeout: HTTP timeout in seconds for requests made with this client
        auth: Optional httpx auth that sets the Authorization header per request,
            overriding the static one built from access_token

    Returns:
        Configured AuthenticatedClient instance ready for API calls
    """
    headers = {"User-Agent": agent_header} if agent_header else {}
    url = api_url.rstrip("/").removesuffix("/api")

    # Configure httpx args with proxy if specified
    httpx_args: dict[str, object] = {}
    if proxy:
        httpx_args["proxy"] = proxy
    if auth is not None:
        httpx_args["auth"] = auth

    return AuthenticatedClient(
        base_url=url,
        token=access_token,
        prefix=token_prefix if token_prefix is not None else static_token_prefix(access_token),
        timeout=httpx.Timeout(timeout),
        headers=headers,
        verify_ssl=verify_ssl,
        httpx_args=httpx_args,
    )


class OIDCAuthError(Exception):
    """Raised when a JWT access token cannot be obtained from the OIDC provider."""


# Cache of OIDC access tokens keyed by (token_url, client_id). Each entry is
# (access_token, expiry_monotonic). Avoids hitting the provider on every client
# construction (handlers/reconciliation build a client per message/iteration).
_OIDC_TOKEN_CACHE: dict[tuple[str, str], tuple[str, float]] = {}
_OIDC_TOKEN_CACHE_LOCK = threading.Lock()
# Refresh a cached token this many seconds before it actually expires, so a
# token handed out near the boundary does not expire mid-request.
_OIDC_TOKEN_EXPIRY_MARGIN = 30
# Fallback lifetime when the provider response omits expires_in.
_OIDC_TOKEN_FALLBACK_TTL = 300


def fetch_oidc_token(
    oidc_token_url: str,
    client_id: str,
    client_secret: str,
    verify_ssl: bool = True,
    proxy: str | None = None,
    timeout: float = DEFAULT_OIDC_TIMEOUT,
) -> str:
    """Fetch (and cache) a JWT access token via the OIDC client_credentials grant.

    Tokens are cached per (token_url, client_id) until shortly before they
    expire (using the response's ``expires_in``), so repeated client
    construction does not request a fresh token on every call.

    Args:
        oidc_token_url: Full URL of the OIDC token endpoint
        client_id: OIDC client ID
        client_secret: OIDC client secret
        verify_ssl: Whether to verify the provider's TLS certificate
        proxy: Optional proxy URL used to reach the provider
        timeout: HTTP timeout in seconds for the token request

    Returns:
        Access token string from the OIDC provider response

    Raises:
        OIDCAuthError: if the provider response does not contain an access token
    """
    cache_key = (oidc_token_url, client_id)
    with _OIDC_TOKEN_CACHE_LOCK:
        cached = _OIDC_TOKEN_CACHE.get(cache_key)
        if cached is not None:
            token, expiry = cached
            if time.monotonic() < expiry - _OIDC_TOKEN_EXPIRY_MARGIN:
                return token

    # Fetch outside the lock to avoid blocking other offerings during network I/O.
    # An empty proxy (the global_proxy default) means none; httpx rejects "".
    with httpx.Client(verify=verify_ssl, proxy=proxy or None, timeout=timeout) as client:
        response = client.post(
            oidc_token_url,
            data={
                "grant_type": "client_credentials",
                "client_id": client_id,
                "client_secret": client_secret,
            },
        )
    response.raise_for_status()
    payload = response.json()
    token = payload.get("access_token")
    if not token:
        msg = f"OIDC provider at {oidc_token_url} did not return an access_token"
        raise OIDCAuthError(msg)

    expires_in = payload.get("expires_in")
    try:
        ttl = float(expires_in) if expires_in is not None else _OIDC_TOKEN_FALLBACK_TTL
    except (TypeError, ValueError):
        ttl = _OIDC_TOKEN_FALLBACK_TTL
    with _OIDC_TOKEN_CACHE_LOCK:
        _OIDC_TOKEN_CACHE[cache_key] = (token, time.monotonic() + ttl)
    return token


class OfferingAuth(httpx.Auth):
    """Authorization header for an offering, resolved on every request.

    Static tokens are sent as ``Token <token>``, personal access tokens as
    ``Bearer <token>``. For OIDC-only offerings the
    bearer JWT is looked up per request through ``fetch_oidc_token``, so a
    long-lived client keeps working after the token it started with expires;
    a cache hit costs only a dictionary lookup.
    """

    def __init__(
        self,
        offering: structures.Offering,
        proxy: str | None = None,
        timeout: float = DEFAULT_OIDC_TIMEOUT,
    ) -> None:
        """Remember the offering whose credentials authorize requests."""
        self.offering = offering
        self.proxy = proxy
        self.timeout = timeout

    def authorization(self) -> str:
        """Return the current Authorization header value."""
        token = self.offering.waldur_api_token
        if token:
            return f"{static_token_prefix(token)} {token}"
        token = fetch_oidc_token(
            self.offering.oidc_token_url,  # ty: ignore[invalid-argument-type]
            self.offering.oidc_client_id,  # ty: ignore[invalid-argument-type]
            self.offering.oidc_client_secret,  # ty: ignore[invalid-argument-type]
            self.offering.verify_ssl,
            self.proxy,
            timeout=self.timeout,
        )
        return f"Bearer {token}"

    def auth_flow(self, request: httpx.Request):  # noqa: ANN201
        """Set the Authorization header on each outgoing request."""
        request.headers["Authorization"] = self.authorization()
        yield request


def get_client_for_offering(
    offering: structures.Offering,
    agent_header: str | None = None,
    proxy: str | None = None,
    timeout: float | None = None,
) -> AuthenticatedClient:
    """Create an authenticated Waldur API client from an Offering configuration.

    If waldur_api_token is set, uses it directly as a static token (``Token``
    prefix, or ``Bearer`` for a personal access token). Otherwise obtains a JWT
    from the configured OIDC provider (``Bearer`` prefix), reusing a cached token
    until it nears expiry.

    Args:
        offering: Offering configuration containing API URL and auth settings
        agent_header: Optional User-Agent string for HTTP requests
        proxy: Optional proxy URL (e.g., 'socks5://localhost:12345'). Defaults to
            the configuration's global_proxy; an empty value means no proxy.
        timeout: HTTP timeout in seconds applied to both the OIDC token request
            and the returned client. Defaults to the long agent timeouts.

    Returns:
        Configured AuthenticatedClient instance ready for API calls
    """
    # httpx rejects proxy="" outright, so an unset proxy must become None.
    proxy = proxy or offering.global_proxy or None
    auth: OfferingAuth | None = None
    if offering.waldur_api_token:
        token = offering.waldur_api_token
        token_prefix = static_token_prefix(token)
    else:
        # Fetch once up front so a misconfigured provider fails here, then let
        # OfferingAuth refresh the JWT per request for long-lived clients.
        auth = OfferingAuth(
            offering, proxy, DEFAULT_OIDC_TIMEOUT if timeout is None else timeout
        )
        token = fetch_oidc_token(
            offering.oidc_token_url,  # ty: ignore[invalid-argument-type]
            offering.oidc_client_id,  # ty: ignore[invalid-argument-type]
            offering.oidc_client_secret,  # ty: ignore[invalid-argument-type]
            offering.verify_ssl,
            proxy,
            timeout=DEFAULT_OIDC_TIMEOUT if timeout is None else timeout,
        )
        token_prefix = "Bearer"  # noqa: S105
    return get_client(
        offering.waldur_api_url,
        token,
        agent_header,
        offering.verify_ssl,
        proxy,
        token_prefix,
        timeout=DEFAULT_CLIENT_TIMEOUT if timeout is None else timeout,
        auth=auth,
    )


def is_uuid(value: str) -> bool:
    """Validate if a string represents a valid UUID.

    Args:
        value: String to validate as UUID

    Returns:
        True if the string is a valid UUID, False otherwise
    """
    try:
        UUID(value)
        return True
    except ValueError:
        return False


def format_waldur_error_details(
    exc: Exception, expose_backend_error_details: bool
) -> tuple[str, str]:
    """Return (error_message, error_traceback) to send to Waldur."""
    if expose_backend_error_details:
        return str(exc), traceback.format_exc()

    if isinstance(exc, BackendError):
        return str(exc), ""

    return "Internal backend error. Please contact the service provider.", ""


def _add_apm_logging_handler() -> None:
    """Add a logging handler that forwards ERROR+ records to Elastic APM.

    Mirrors Sentry's LoggingIntegration default behaviour: captures exceptions
    """
    import logging  # noqa: PLC0415

    import elasticapm  # noqa: PLC0415

    class _ApmHandler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            client = elasticapm.get_client()
            if client is None:
                return
            if record.exc_info and record.exc_info[0] is not None:
                client.capture_exception(exc_info=record.exc_info)
            else:
                client.capture_message(record.getMessage(), level=record.levelname.lower())

    logging.getLogger().addHandler(_ApmHandler(level=logging.ERROR))


def load_configuration(
    config_file_path: str,
    user_agent_suffix: str = "generic",
    log_stream: TextIO | None = None,
) -> structures.WaldurAgentConfiguration:
    """Load configuration from YAML file with Pydantic validation.

    Args:
        config_file_path: Path to the YAML configuration file
        user_agent_suffix: Suffix to add to the user agent string (e.g., "sync", "order-process")
        log_stream: Where log lines go; stdout when None

    Returns:
        Configuration object with offerings loaded from file

    Raises:
        FileNotFoundError: If the configuration file cannot be found
        yaml.YAMLError: If the configuration file is malformed
        pydantic.ValidationError: If the configuration data is invalid
    """
    with Path(config_file_path).open(encoding="UTF-8") as stream:
        raw_config = yaml.safe_load(stream)

    user_agent = f"waldur-site-agent-{user_agent_suffix}/{WALDUR_SITE_AGENT_VERSION}"
    try:
        # Parse and validate the configuration using Pydantic; offerings with
        # configuration_source: waldur are read from Waldur here.
        root_config = structures.RootConfiguration(**raw_config)
        configuration = root_config.to_agent_configuration(user_agent=user_agent)

        # Handle Sentry configuration - initialize if DSN is provided
        if configuration.sentry_dsn:
            import sentry_sdk  # noqa: PLC0415

            from .sentry import before_breadcrumb, before_send  # noqa: PLC0415

            sentry_sdk.init(
                dsn=configuration.sentry_dsn,
                before_send=before_send,
                before_breadcrumb=before_breadcrumb,
                # An exception event carries every frame's locals, and the frames
                # that mint an S3 key hold the secret as a bare string: croit's
                # create_user_key takes it as an argument, and _request holds both
                # the params dict and the signed URL. before_send is no defence --
                # it never sees frame vars, and the query-parameter scrubber needs a
                # name=value shape a lone secret does not have. The cost is losing
                # locals on every event in the agent, which is the price of this
                # being the error path of the code that handles credentials.
                include_local_variables=False,
            )

        # Handle Elastic APM configuration - initialize if server URL is provided
        if configuration.elastic_apm_server_url:
            import elasticapm  # noqa: PLC0415

            elasticapm.Client(
                service_name="waldur-site-agent",
                server_url=configuration.elastic_apm_server_url,
                # The same reason as Sentry's include_local_variables=False above:
                # APM collects every frame's locals on an error by default, and the
                # frames that rotate or mint a key hold its plaintext.
                collect_local_variables="off",
            )
            elasticapm.instrument()

    except Exception as e:
        # Provide helpful error messages for configuration validation failures
        if "ValidationError" in str(type(e)):
            raise ValueError(f"Configuration validation failed: {e}") from e
        raise

    # Set version and user agent for all configurations
    configuration.waldur_site_agent_version = WALDUR_SITE_AGENT_VERSION
    configuration.waldur_user_agent = user_agent
    configuration.config_file_path = config_file_path

    # Configure logger with the specified log level
    configure_logger(configuration.log_level, log_stream)

    # Add APM logging handler after configure_logger (which clears handlers) so it persists
    if configuration.elastic_apm_server_url:
        _add_apm_logging_handler()

    return configuration


def add_config_file_argument(parser: argparse.ArgumentParser) -> None:
    """Add the shared ``-c`` / ``--config-file`` option.

    The agent and the one-shot commands take the provider settings from the
    same flag, with the same default path.
    """
    parser.add_argument(
        "--config-file",
        "-c",
        help="Path to the config file with provider settings; "
        "default is waldur-site-agent-config.yaml",
        dest="config_file_path",
        default="waldur-site-agent-config.yaml",
        required=False,
    )


def init_configuration() -> structures.WaldurAgentConfiguration:
    """Initialize agent configuration from CLI arguments and config file.

    Parses command-line arguments, loads the YAML configuration file,
    and creates offering configurations. Also initializes Sentry and
    Elastic APM if configured, and sets up user agent strings for
    different modes.

    Returns:
        Complete agent configuration with all offerings and settings

    Raises:
        FileNotFoundError: If the configuration file cannot be found
        yaml.YAMLError: If the configuration file is malformed
    """
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--mode",
        "-m",
        help="Agent mode, choices: order_process, report "
        "membership_sync and event_process; default is order_process",
        choices=["order_process", "report", "membership_sync", "event_process"],
        default="order_process",
    )

    add_config_file_argument(parser)

    cli_args = parser.parse_args()
    config_file_path = cli_args.config_file_path
    agent_mode = cli_args.mode

    # Ensure JSON logging is configured before any log output.
    configure_logger()

    logger.info("Using %s as a config source", config_file_path)

    # Load base configuration with mode-specific user agent
    try:
        configuration = load_configuration(config_file_path, user_agent_suffix=agent_mode)
    except configuration_source.ConfigurationSourceError as exc:
        # Expected operator errors (Waldur unreachable, a forbidden local key, a
        # missing secret): one readable line and a non-zero exit, not a traceback.
        logger.error("Cannot load the configuration from %s: %s", config_file_path, exc)
        raise SystemExit(1) from exc

    # Add CLI-specific configuration
    configuration.waldur_site_agent_mode = agent_mode

    return configuration


def init_configuration_from_file(config_file_path: str) -> structures.WaldurAgentConfiguration:
    """Initialize agent configuration from a specific config file path.

    This function is useful for testing and cases where the configuration
    file path is known without needing CLI argument parsing.

    Args:
        config_file_path: Path to the YAML configuration file

    Returns:
        Complete agent configuration with all offerings and settings

    Raises:
        FileNotFoundError: If the configuration file cannot be found
        yaml.YAMLError: If the configuration file is malformed
    """
    logger.info("Loading configuration from %s", config_file_path)

    # Load base configuration
    configuration = load_configuration(config_file_path, user_agent_suffix="testing")

    # Add default mode for testing
    configuration.waldur_site_agent_mode = "order_process"

    return configuration


def get_backend_for_offering(
    offering: structures.Offering, backend_type_key: str
) -> tuple[BaseBackend, str]:
    """Create and initialize a backend instance for the specified offering.

    Uses the plugin discovery system to find and instantiate the appropriate
    backend class based on the offering's configuration.

    Args:
        offering: The offering configuration
        backend_type_key: Key to determine which backend type to use
                         (e.g., 'order_processing_backend', 'reporting_backend')

    Returns:
        Initialized backend instance with version as a second value,
        or UnknownBackend if type not supported
    """
    backend_type = getattr(offering, backend_type_key, "")
    backend_info = BACKENDS.get(backend_type)
    if not backend_info:
        if backend_type:
            logger.error("Unsupported backend type for %s: %s", backend_type_key, backend_type)
        return UnknownBackend(backend_type), "unknown"

    backend_class, dist_name, dist_version = backend_info

    logger.info(
        "Using %s backend (distro %s, version %s) for %s offering",
        backend_type,
        dist_name,
        dist_version,
        offering.name,
    )

    return backend_class(offering.backend_settings, offering.backend_components_dict), dist_version


def get_backend_class_for_offering(
    offering: structures.Offering, backend_type_key: str = "order_processing_backend"
) -> type[BaseBackend] | None:
    """Resolve the backend class for an offering without instantiating it.

    Class-level capability flags can be read from the class alone. Constructing
    a backend opens real clients (Kubernetes, Harbor, OpenNebula...) and raises
    when its settings are incomplete, so callers that only need to inspect a
    capability must not pay that cost for offerings they will skip.

    Args:
        offering: The offering configuration
        backend_type_key: Key to determine which backend type to use

    Returns:
        The backend class, or None when the backend type is not registered.
    """
    backend_type = getattr(offering, backend_type_key, "")
    backend_info = BACKENDS.get(backend_type)
    if not backend_info:
        return None
    return backend_info[0]


def get_offering_backend(
    offering: structures.Offering, backend_type_key: str = "order_processing_backend"
) -> BaseBackend:
    """Get backend instance for the specified offering (alias for test compatibility).

    This is an alias function for test compatibility. It defaults to the order_processing_backend.

    Args:
        offering: The offering configuration
        backend_type_key: Key to determine which backend type to use

    Returns:
        Initialized backend instance, or UnknownBackend if type not supported
    """
    backend, _ = get_backend_for_offering(offering, backend_type_key)
    return backend


def mark_waldur_resources_as_erred(
    waldur_rest_client: AuthenticatedClient,
    resources: list[WaldurResource],
    error_details: dict[str, str],
) -> None:
    """Mark multiple resources as ERRED in Waldur with error details.

    This utility function handles batch error reporting for resources
    that have encountered processing failures.

    Args:
        waldur_rest_client: Authenticated Waldur API client
        resources: List of resources to mark as erred
        error_details: Dictionary containing 'error_message' and 'error_traceback'
    """
    logger.info("Marking Waldur resources as ERRED")
    for resource in resources:
        logger.info("Marking %s resource as ERRED", resource.name)
        try:
            request_body = ResourceSetStateErredRequest(
                error_message=error_details.get("error_message", ""),
                error_traceback=error_details.get("error_traceback", ""),
            )
            marketplace_provider_resources_set_as_erred.sync_detailed(
                uuid=present(resource.uuid, "resource.uuid"),
                client=waldur_rest_client,
                body=request_body,
            )
        except (
            UnexpectedStatus,
            httpx.TransportError,
            backend_exceptions.MissingApiFieldError,
        ) as e:
            # One resource that cannot be marked must not stop the others: the
            # caller is usually walking every resource of the offering.
            logger.exception(
                "Waldur REST client error while setting resource state to Erred %s: %s",
                resource.backend_id,
                e,
            )


def load_offering_components() -> None:
    """Load and create offering components in Waldur from configuration.

    This function reads the agent configuration and creates or updates
    offering components in Waldur to match the backend component definitions.
    Used during initial setup or when component definitions change.
    """
    configuration = init_configuration()
    logger.warning(
        "waldur_site_load_components is deprecated and will be removed: configure the "
        "offering's components in Waldur and set configuration_source: waldur on the "
        "offering so the agent reads them from there (see docs/configuration.md)"
    )
    for offering in configuration.waldur_offerings:
        if offering.configuration_source == configuration_source.SOURCE_WALDUR:
            logger.info(
                "Skipping %s offering: its configuration comes from Waldur, "
                "which already has its components",
                offering.name,
            )
            continue
        logger.info("Processing %s offering", offering.name)
        waldur_rest_client = get_client_for_offering(
            offering, configuration.waldur_user_agent, configuration.global_proxy
        )

        load_components_to_waldur(
            waldur_rest_client,
            offering.api_uuid,
            offering.name,
            offering.backend_components,
        )


def extend_backend_components(
    offering: structures.Offering, waldur_offering_components: list[OfferingComponent]
) -> None:
    """Synchronize local configuration with Waldur offering components.

    Fetches component definitions from Waldur and adds any missing components
    to the local offering configuration. This ensures consistency between
    the agent's configuration and Waldur's offering definition.

    Args:
        offering: Local offering configuration to extend
        waldur_offering_components: Component definitions from Waldur
    """
    logger.info("Loading Waldur components to the local config")
    remote_components: dict[str, OfferingComponent] = {
        present(item.type_, "component.type"): item for item in waldur_offering_components
    }
    missing_component_types = set(remote_components.keys()) - set(
        offering.backend_components.keys()
    )

    if missing_component_types:
        logger.info("Component types to add: %s", ", ".join(missing_component_types))
    else:
        logger.info("All remote components already exist in backend configuration, nothing to add")
    for missing_component_type in missing_component_types:
        logger.info("Loading %s", missing_component_type)
        remote_component_info = remote_components[missing_component_type]
        # Handle potential Unset values from remote component info
        limit: float | None = (
            float(cast("int", remote_component_info.limit_amount))
            if (
                remote_component_info.limit_amount is not UNSET
                and remote_component_info.limit_amount is not None
            )
            else None
        )
        measured_unit = remote_component_info.measured_unit or ""
        unit_factor = (
            float(cast("int", remote_component_info.unit_factor))
            if (
                remote_component_info.unit_factor is not UNSET
                and remote_component_info.unit_factor is not None
            )
            else 1.0
        )
        billing_type_str = (
            str(remote_component_info.billing_type)
            if remote_component_info.billing_type
            else "usage"
        )
        accounting_type = structures.AccountingType(billing_type_str)
        label = remote_component_info.name or ""

        component_info = structures.BackendComponent(
            limit=limit,
            measured_unit=measured_unit,
            unit_factor=unit_factor,
            accounting_type=accounting_type,
            label=label,
        )
        offering.backend_components[missing_component_type] = component_info


_OPTIONAL_COMPONENT_FIELDS = (
    "description",
    "min_value",
    "max_value",
    "max_available_limit",
    "default_limit",
    "limit_period",
    "article_code",
    "is_boolean",
    "is_prepaid",
    "min_prepaid_duration",
    "max_prepaid_duration",
    "prepaid_duration_step",
    "min_renewal_duration",
    "max_renewal_duration",
    "renewal_duration_step",
)


def _build_component_kwargs(component_info: dict, component_type: str = "") -> dict:
    """Extract optional OfferingComponentRequest fields from component config.

    Args:
        component_info: Dictionary of component configuration values
        component_type: Component the values belong to, for the log

    Returns:
        Dictionary of kwargs to pass to OfferingComponentRequest/UpdateOfferingComponentRequest
    """
    kwargs = {}
    # Waldur stores unit_factor as an integer and refuses a fraction, which would lose the
    # whole component's update; such a value stays in the agent and Waldur keeps its own.
    unit_factor = component_info.get("unit_factor")
    if unit_factor is not None:
        if float(unit_factor).is_integer():
            kwargs["unit_factor"] = int(unit_factor)
        else:
            logger.warning(
                "Component %s: unit_factor %s is not a whole number, which Waldur cannot store; "
                "it is not sent and Waldur keeps its own value",
                component_type,
                unit_factor,
            )
    for field in _OPTIONAL_COMPONENT_FIELDS:
        if field in component_info and component_info[field] is not None:
            value = component_info[field]
            if field == "limit_period":
                value = LimitPeriodEnum(value)
            kwargs[field] = value

    # ONE_TIME accounting type implies prepaid billing
    if component_info.get("accounting_type") == "one":
        kwargs.setdefault("is_prepaid", True)

    return kwargs


def _get_limit_period_enum(
    value: BlankEnum | LimitPeriodEnum | None | Unset,
) -> LimitPeriodEnum | None:
    """Convert API/client limit period values to LimitPeriodEnum when set."""
    if value is UNSET or value is None:
        return None
    if isinstance(value, LimitPeriodEnum):
        return value
    return LimitPeriodEnum(value)


# Where Waldur's answer to a failed component write is cut in the log.
_MAX_REFUSAL_DETAIL = 300


def _log_refused_component_write(
    response: Response, action: str, component_type: str, offering_name: str
) -> None:
    """Warn when Waldur answers a component write with an error; the client does not raise."""
    status = int(response.status_code)
    if status < HTTPStatus.BAD_REQUEST:
        return
    detail = response.content.decode(errors="replace")[:_MAX_REFUSAL_DETAIL]
    logger.warning(
        "Could not %s component %s of offering %s: Waldur answered HTTP %s: %s",
        action,
        component_type,
        offering_name,
        status,
        detail,
    )


def load_components_to_waldur(
    waldur_rest_client: AuthenticatedClient,
    offering_uuid: UUID,
    offering_name: str,
    components: dict,
) -> None:
    """Create or update offering components in Waldur.

    Processes the component definitions from the configuration and creates
    or updates the corresponding components in Waldur. Handles both new
    component creation and limit updates for existing components.

    Args:
        waldur_rest_client: Authenticated Waldur API client
        offering_uuid: UUID of the target offering in Waldur
        offering_name: Name of the offering (for logging)
        components: Dictionary of component definitions from configuration
    """
    logger.info(
        "Creating offering components data for the following resources: %s",
        ", ".join(components.keys()),
    )
    waldur_offering = marketplace_provider_offerings_retrieve.sync(
        client=waldur_rest_client,
        uuid=offering_uuid,
        field=[ProviderOfferingDetailsFieldEnum.COMPONENTS],
    )
    waldur_offering_components: dict[str, OfferingComponent] = {
        present(component.type_, "component.type"): component
        for component in present(waldur_offering.components, "offering.components")
    }
    for component_type, component_info in components.items():
        component_info = component_info.to_dict()
        try:
            limit_amount = component_info.get("limit")
            accounting_type = component_info["accounting_type"]
            label = component_info["label"]
            extra_kwargs = _build_component_kwargs(component_info, component_type)

            if component_type in waldur_offering_components:
                existing_component = waldur_offering_components[component_type]
                if "limit_period" not in extra_kwargs:
                    existing_limit_period = _get_limit_period_enum(existing_component.limit_period)
                    if existing_limit_period is not None:
                        extra_kwargs["limit_period"] = existing_limit_period
                logger.info(
                    "Offering component %s already exists, updating limit from %s to %s %s.",
                    component_type,
                    existing_component.limit_amount,
                    component_info.get("limit"),
                    component_info["measured_unit"],
                )
                component_update_body = UpdateOfferingComponentRequest(
                    uuid=present(existing_component.uuid, "component.uuid"),
                    billing_type=BillingTypeEnum(accounting_type),
                    type_=component_type,
                    name=label,
                    measured_unit=component_info["measured_unit"],
                    limit_amount=limit_amount,
                    **extra_kwargs,
                )
                response = marketplace_provider_offerings_update_offering_component.sync_detailed(
                    client=waldur_rest_client,
                    uuid=offering_uuid,
                    body=component_update_body,
                )
                _log_refused_component_write(response, "update", component_type, offering_name)
            else:
                logger.info(
                    "Creating offering component %s with type %s and limit %s %s.",
                    component_type,
                    component_info["accounting_type"],
                    component_info.get("limit"),
                    component_info["measured_unit"],
                )
                component = OfferingComponentRequest(
                    billing_type=BillingTypeEnum(accounting_type),
                    type_=component_type,
                    name=label,
                    measured_unit=component_info["measured_unit"],
                    limit_amount=limit_amount,
                    **extra_kwargs,
                )
                response = marketplace_provider_offerings_create_offering_component.sync_detailed(
                    client=waldur_rest_client, uuid=offering_uuid, body=component
                )
                _log_refused_component_write(response, "create", component_type, offering_name)
        except Exception as e:
            logger.info(
                "Unable to create or update a component %s for offering %s (%s):",
                component_info["label"],
                offering_name,
                offering_uuid,
            )
            logger.exception(e)


def get_current_user_from_client(waldur_rest_client: AuthenticatedClient) -> UserMe:
    """Retrieve current authenticated user information from Waldur.

    Args:
        waldur_rest_client: Authenticated Waldur API client

    Returns:
        UserMe object containing current user details and permissions
    """
    return users_me_retrieve.sync(client=waldur_rest_client)


def _describe_waldur_error(err: Exception) -> str:
    """One line for a failed Waldur call, naming bad credentials as such."""
    if isinstance(err, UnexpectedStatus):
        if err.status_code in (401, 403):
            return (
                f"authentication failed (HTTP {err.status_code}): check waldur_api_token "
                "or the OIDC settings, and that the account manages this offering"
            )
        return f"HTTP {err.status_code} from {err.url}"
    if isinstance(err, httpx.TransportError):
        return f"cannot reach Waldur: {err}"
    return str(err)


def diagnostics() -> int:
    """Perform comprehensive system diagnostics for all offerings.

    Checks connectivity to Waldur, validates offering configurations,
    tests backend availability, and reports system status. This function
    is used by the diagnostic command to verify agent setup.

    Returns:
        0 if all diagnostics pass, 1 if any issues are detected
    """
    configuration = init_configuration()
    issues_found = False
    logger.info("-" * 10 + "DIAGNOSTICS START" + "-" * 10)
    logger.info("Provided settings:")
    format_string = "{:<30} = {:<10}"

    if structures.AgentMode.ORDER_PROCESS.value == configuration.waldur_site_agent_mode:
        logger.info(
            "Agent is running in %s mode - "
            "pulling orders from Waldur and creating resources in backend",
            structures.AgentMode.ORDER_PROCESS.name,
        )
    if structures.AgentMode.REPORT.value == configuration.waldur_site_agent_mode:
        logger.info(
            "Agent is running in %s mode - pushing usage data to Waldur",
            structures.AgentMode.REPORT.name,
        )
    if structures.AgentMode.MEMBERSHIP_SYNC.value == configuration.waldur_site_agent_mode:
        logger.info(
            "Agent is running in %s mode - pushing membership data to Waldur",
            structures.AgentMode.MEMBERSHIP_SYNC.name,
        )

    if structures.AgentMode.EVENT_PROCESS.value == configuration.waldur_site_agent_mode:
        logger.info(
            "Agent is running in %s mode - processing data from Waldur in event-based approach",
            structures.AgentMode.EVENT_PROCESS.name,
        )

    for offering in configuration.waldur_offerings:
        format_string = "{:<30} = {:<10}"
        offering_name = offering.name
        offering_api_url = offering.api_url

        logger.info(format_string.format("Offering name", offering_name))
        logger.info(format_string.format("Offering UUID", offering.uuid))
        logger.info(format_string.format("Waldur API URL", offering_api_url))
        logger.info(format_string.format("SENTRY_DSN", str(configuration.sentry_dsn)))
        logger.info(
            format_string.format(
                "ELASTIC_APM_SERVER_URL", str(configuration.elastic_apm_server_url)
            )
        )

        waldur_rest_client = get_client_for_offering(
            offering, configuration.waldur_user_agent, configuration.global_proxy
        )

        offering_data = None
        try:
            current_user = get_current_user_from_client(waldur_rest_client)
            print_current_user(current_user)
            offering_data = marketplace_provider_offerings_retrieve.sync(
                client=waldur_rest_client,
                uuid=offering.api_uuid,
                field=[
                    ProviderOfferingDetailsFieldEnum.UUID,
                    ProviderOfferingDetailsFieldEnum.NAME,
                    ProviderOfferingDetailsFieldEnum.CUSTOMER_NAME,
                    ProviderOfferingDetailsFieldEnum.STATE,
                    ProviderOfferingDetailsFieldEnum.COMPONENTS,
                    ProviderOfferingDetailsFieldEnum.BACKEND_ID,
                ],
            )
            logger.info("Offering uuid: %s", offering_data.uuid)
            logger.info("Offering name: %s", offering_data.name)
            logger.info("Offering org: %s", offering_data.customer_name)
            logger.info("Offering state: %s", offering_data.state)

            logger.info("Offering components:")
            format_string = "{:<10} {:<10} {:<10} {:<10}"
            headers = ["Type", "Name", "Unit", "Limit"]
            logger.info(format_string.format(*headers))
            components = [
                [
                    component.type_,
                    component.name,
                    component.measured_unit,
                    component.limit_amount or "",
                ]
                for component in offering_data.components or []
            ]
            for component in components:
                logger.info(format_string.format(*component))

            logger.info("")
        except (UnexpectedStatus, httpx.TransportError, ValueError) as err:
            logger.error("Unable to fetch offering data: %s", _describe_waldur_error(err))
            issues_found = True

        logger.info("")
        try:
            orders = marketplace_orders_list.sync_all(
                client=waldur_rest_client,
                offering_uuid=offering.api_uuid,
                state=[
                    OrderState.PENDING_PROVIDER,
                    OrderState.EXECUTING,
                ],
                field=[
                    OrderDetailsFieldEnum.PROJECT_NAME,
                    OrderDetailsFieldEnum.TYPE,
                    OrderDetailsFieldEnum.STATE,
                ],
            )
            logger.info("Active orders:")
            format_string = "{:<10} {:<10} {:<10}"
            headers = ["Project", "Type", "State"]
            logger.info(format_string.format(*headers))
            for order in orders:
                logger.info(format_string.format(order.project_name, order.type_, order.state))
        except (UnexpectedStatus, httpx.TransportError, ValueError) as err:
            logger.error("Unable to fetch orders: %s", _describe_waldur_error(err))
            issues_found = True

        backend, _ = get_backend_for_offering(offering, "order_processing_backend")

        # Cross-validate offering backend_id with backend cluster_name
        offering_backend_id = getattr(offering_data, "backend_id", UNSET)
        if not isinstance(offering_backend_id, type(UNSET)) and offering_backend_id:
            logger.info("Offering backend_id (cluster): %s", offering_backend_id)
            backend_cluster = getattr(backend, "cluster_name", None)
            if backend_cluster and backend_cluster != offering_backend_id:
                logger.error(
                    "Mismatch: backend_settings.cluster_name=%s but "
                    "offering backend_id=%s. These must match.",
                    backend_cluster,
                    offering_backend_id,
                )
                return 1
            if not backend_cluster:
                logger.warning(
                    "Offering has backend_id=%s but backend_settings has no "
                    "cluster_name configured. Consider adding "
                    'cluster_name: "%s" to backend_settings.',
                    offering_backend_id,
                    offering_backend_id,
                )

        if not backend.diagnostics():
            return 1

    logger.info("-" * 10 + "DIAGNOSTICS END" + "-" * 10)

    return 1 if issues_found else 0


def create_homedirs_for_offering_users() -> None:
    """Create home directories for all offering users.

    This utility function creates home directories for users associated
    with offerings that have home directory creation enabled. Any backend
    declaring ``supports_user_homedirs`` participates; the per-offering
    ``enable_user_homedir_account_creation`` setting can still opt out.
    """
    configuration = init_configuration()
    for offering in configuration.waldur_offerings:
        if not offering.backend_settings.get("enable_user_homedir_account_creation", True):
            continue

        # Read the capability off the class. Instantiating every offering's
        # backend just to skip it would open unrelated clients and let one
        # misconfigured offering abort homedir creation for all the others.
        backend_class = get_backend_class_for_offering(offering, "order_processing_backend")

        if backend_class is None or not backend_class.supports_user_homedirs:
            logger.info(
                "Backend %s of offering %s does not support homedir creation, skipping",
                offering.backend_type,
                offering.name,
            )
            continue

        logger.info("Creating homedirs for %s offering users", offering.name)

        # One offering's unreachable backend or API must not cost the remaining
        # offerings their homedirs — this command sweeps all of them in one run.
        try:
            waldur_rest_client = get_client_for_offering(
                offering, configuration.waldur_user_agent, configuration.global_proxy
            )
            offering_users = marketplace_offering_users_list.sync_all(
                client=waldur_rest_client,
                offering_uuid=[offering.api_uuid],
                state=[OfferingUserState.OK],
                is_restricted=False,
                field=[OfferingUserFieldEnum.USERNAME],
            )

            offering_user_usernames: set[str] = {
                offering_user.username
                for offering_user in offering_users
                if offering_user.username
            }
            umask = offering.backend_settings.get("default_homedir_umask", "0077")
            offering_backend, _ = get_backend_for_offering(offering, "order_processing_backend")
            offering_backend.create_user_homedirs(offering_user_usernames, umask)
        except Exception:
            logger.exception("Failed to create homedirs for offering %s", offering.name)
            continue


def print_current_user(current_user: UserMe) -> None:
    """Log detailed information about a Waldur user.

    Displays user details including username, full name, staff status,
    and all associated permissions with their scopes and expiration times.

    Args:
        current_user: UserMe object to display information for
    """
    logger.info("Current user username: %s", current_user.username)
    logger.info("Current user full name: %s", current_user.full_name)
    logger.info("Current user is staff: %s", current_user.is_staff or False)
    if current_user.is_staff:
        return
    if current_user.permissions:
        logger.info("List of permissions:")
        for permission in current_user.permissions:
            logger.info("Role name: %s", permission.role_name)
            logger.info("Scope type: %s", permission.scope_type)
            logger.info("Scope name: %s", permission.scope_name)
            logger.info("Scope UUID: %s", permission.scope_uuid)
            logger.info("Expiration time: %s", permission.expiration_time)
    else:
        logger.info("User has no role permissions.")


def get_username_management_backend(
    offering: structures.Offering,
) -> tuple[AbstractUsernameManagementBackend, str]:
    """Create username management backend instance for the offering.

    Uses the plugin discovery system to instantiate the appropriate
    username management backend based on the offering configuration.

    Args:
        offering: Offering configuration specifying the backend to use

    Returns:
        Username management backend instance, or UnknownUsernameManagementBackend
        if the specified backend is not available
    """
    username_management_setting = offering.username_management_backend

    if username_management_setting is None:
        logger.error(
            "No username_management_backend is set for offering %s, using the default one",
            offering.name,
        )
        return UnknownUsernameManagementBackend(), "unknown"

    backend_info = USERNAME_BACKENDS.get(username_management_setting)
    if backend_info is None:
        logger.warning(
            "Username management backend '%s' is not installed for offering %s. "
            "Available backends: %s. Falling back to default.",
            username_management_setting,
            offering.name,
            list(USERNAME_BACKENDS.keys()),
        )
        return UnknownUsernameManagementBackend(), "unknown"
    backend_class, dist_name, dist_version = backend_info

    logger.info(
        "Using %s backend (distro %s, version %s) for %s offering",
        username_management_setting,
        dist_name,
        dist_version,
        offering.name,
    )

    return (
        backend_class(backend_settings=offering.backend_settings, offering=offering),
        dist_version,
    )


#: What a username backend's ``release_users`` needs about each offering user:
#: enough to name the account, to tell what Waldur thinks of it, and to look
#: for the same person's other accounts on the same provider.
RELEASE_OFFERING_USER_FIELDS: list[OfferingUserFieldEnum] = [
    OfferingUserFieldEnum.UUID,
    OfferingUserFieldEnum.USERNAME,
    OfferingUserFieldEnum.USER_UUID,
    OfferingUserFieldEnum.USER_USERNAME,
    OfferingUserFieldEnum.USER_EMAIL,
    OfferingUserFieldEnum.STATE,
    OfferingUserFieldEnum.IS_RESTRICTED,
    OfferingUserFieldEnum.OFFERING_UUID,
    OfferingUserFieldEnum.OFFERING_NAME,
    OfferingUserFieldEnum.CUSTOMER_UUID,
]


def get_release_capable_username_backend(
    offering: structures.Offering,
) -> AbstractUsernameManagementBackend | None:
    """The offering's username backend, if it implements ``release_users``.

    The default on the abstract base is a no-op, so for a backend that leaves it
    alone there is nothing to fetch and nothing to call; callers skip the Waldur
    round-trips on ``None``.
    """
    try:
        backend, _ = get_username_management_backend(offering)
    except Exception:
        logger.exception(
            "Could not resolve the username management backend for %s", offering.name
        )
        return None
    if type(backend).release_users is AbstractUsernameManagementBackend.release_users:
        return None
    return backend


def _check_transition(response: object, target: str) -> None:
    status_code = getattr(response, "status_code", None)
    if isinstance(status_code, int) and status_code >= HTTPStatus.BAD_REQUEST:
        msg = f"Transition to {target} rejected with HTTP {status_code}"
        raise BackendError(msg)


def claim_offering_user_deletion(
    offering_user: OfferingUser, waldur_rest_client: AuthenticatedClient
) -> bool:
    """Move the offering user to DELETING *before* touching the provider side.

    This is the compare-and-swap that protects a person who was restored in the
    meantime: Waldur's transition validator refuses ``set_deleting`` for a row
    that is live again (only REQUESTED_DELETION / ERROR_DELETING may become
    DELETING), so a refusal here means "do not tear this account down" rather
    than an error. Returns whether the claim holds; a row already in DELETING
    is ours from an earlier, interrupted attempt.
    """
    state = getattr(offering_user, "state", UNSET)
    if state == OfferingUserState.DELETING:
        return True
    if state not in DEPARTED_OFFERING_USER_STATES:
        return False
    response = marketplace_offering_users_set_deleting.sync_detailed(
        uuid=present(offering_user.uuid, "offering_user.uuid"), client=waldur_rest_client
    )
    status_code = getattr(response, "status_code", None)
    if isinstance(status_code, int) and status_code >= HTTPStatus.BAD_REQUEST:
        logger.info(
            "Waldur refused to move offering user %s (%s) to DELETING (HTTP %s); it was "
            "restored in the meantime, leaving the account alone",
            offering_user.username,
            offering_user.uuid,
            status_code,
        )
        return False
    return True


def complete_offering_user_deletion(
    offering_user: OfferingUser, waldur_rest_client: AuthenticatedClient
) -> None:
    """Mark a claimed (DELETING) offering user DELETED.

    Only DELETING may become DELETED. This is what lets Waldur release the
    provider-wide identity behind the account, so it runs only once the
    provider side is torn down.
    """
    _check_transition(
        marketplace_offering_users_set_deleted.sync_detailed(
            uuid=present(offering_user.uuid, "offering_user.uuid"), client=waldur_rest_client
        ),
        "DELETED",
    )
    logger.info(
        "Marked offering user %s (%s) DELETED in Waldur", offering_user.username, offering_user.uuid
    )


def mark_offering_user_error_deleting(
    offering_user: OfferingUser, waldur_rest_client: AuthenticatedClient
) -> None:
    """Best-effort: make a failed teardown visible in Waldur; the sweep retries it."""
    state = getattr(offering_user, "state", UNSET)
    if state not in (OfferingUserState.REQUESTED_DELETION, OfferingUserState.DELETING):
        return
    try:
        _check_transition(
            marketplace_offering_users_set_error_deleting.sync_detailed(
                uuid=present(offering_user.uuid, "offering_user.uuid"), client=waldur_rest_client
            ),
            "ERROR_DELETING",
        )
    except Exception:
        logger.exception(
            "Could not mark offering user %s (%s) as error deleting",
            offering_user.username,
            offering_user.uuid,
        )


def release_offering_users(
    backend: AbstractUsernameManagementBackend,
    offering: structures.Offering,
    offering_users: list[OfferingUser],
    waldur_rest_client: AuthenticatedClient,
) -> None:
    """Hand departed offering users to the username backend, never raising.

    A failure here must not abort the membership cycle that triggered it: the
    associations are already gone, and the backend gets the same accounts again
    on the next cycle for as long as Waldur keeps them in a deletion state.
    """
    if not offering_users:
        return
    logger.info(
        "Releasing %d departed offering user(s) of %s through the %s backend: %s",
        len(offering_users),
        offering.name,
        offering.username_management_backend,
        ", ".join(sorted(ou.username for ou in offering_users if ou.username)),
    )
    try:
        backend.release_users(offering_users, waldur_rest_client)
    except Exception:
        logger.exception("Failed to release departed offering users of %s", offering.name)


def update_offering_users(
    offering: structures.Offering,
    waldur_rest_client: AuthenticatedClient,
    offering_users: list[OfferingUser],
) -> bool:
    """Generate usernames for offering users and update their state accordingly.

    This method checks if the service provider is allowed to generate usernames
    and attempts to create usernames for users who don't have them assigned.

    Args:
        offering: The offering to process,
        waldur_rest_client: Authenticated Waldur API client
        offering_users: List of offering users to process

    Returns:
        True if any usernames were updated, False otherwise
    """
    if not offering_users:
        return False

    # Early return if username generation is not allowed
    if not _can_generate_usernames(offering, waldur_rest_client):
        return False

    username_management_backend, _ = get_username_management_backend(offering)

    # Skip processing if we have an unknown username management backend
    if isinstance(username_management_backend, UnknownUsernameManagementBackend):
        logger.debug("Skipping username processing - unknown username management backend")
        return False

    # The backend does not own the login name — Waldur does. Never ask it to mint
    # one, and never PATCH a name back over the authoritative value. Checked here
    # rather than in _update_user_username so that both call sites are covered by
    # one log line instead of one per user. Reaching this branch means the offering
    # is misconfigured: _can_generate_usernames above returns False for every
    # policy other than 'service_provider', so a correct setup never gets here.
    if not username_management_backend.is_username_authoritative:
        logger.error(
            "Offering %s (%s) uses the '%s' username management backend, for which "
            "Waldur is the source of truth, but its username_generation_policy is "
            "'service_provider'. Skipping username generation - change the policy "
            "in Waldur, or point the offering at a backend that assigns names.",
            offering.name,
            offering.uuid,
            offering.username_management_backend,
        )
        return False

    # Group users by their current state for efficient processing
    requested_users, pending_users = _group_users_by_state(offering_users)

    changed = False

    # Process requested users first
    if requested_users:
        changed |= _process_requested_users(
            requested_users, username_management_backend, waldur_rest_client, offering
        )

    # Then process pending users
    if pending_users:
        changed |= _process_pending_users(
            pending_users, username_management_backend, waldur_rest_client
        )

    return changed


def _can_generate_usernames(
    offering: structures.Offering, waldur_rest_client: AuthenticatedClient
) -> bool:
    """Check if usernames can be generated by the service provider."""
    offering_details = marketplace_provider_offerings_retrieve.sync(
        client=waldur_rest_client,
        uuid=offering.api_uuid,
        field=[ProviderOfferingDetailsFieldEnum.PLUGIN_OPTIONS],
    )
    plugin_options = present(offering_details.plugin_options, "offering.plugin_options")

    # The agent only generates usernames under the service_provider policy.
    # Other policies are handled by Waldur Mastermind, so the
    # service_provider_can_create_offering_user flag is irrelevant there.
    if plugin_options.username_generation_policy != UsernameGenerationPolicyEnum.SERVICE_PROVIDER:
        return False

    # Check if service provider is allowed to create offering users
    service_provider_can_create = plugin_options.service_provider_can_create_offering_user
    if isinstance(service_provider_can_create, type(UNSET)) or not service_provider_can_create:
        logger.error(
            "Offering %s (%s) uses the 'service_provider' username generation policy but "
            "'service_provider_can_create_offering_user' is not set to True in plugin_options. "
            "OfferingUser creation is disabled, so no usernames will be generated. "
            "Enable the flag in the offering's plugin options.",
            offering.name,
            offering.uuid,
        )
        return False

    return True


def _group_users_by_state(
    offering_users: list[OfferingUser],
) -> tuple[list[OfferingUser], list[OfferingUser]]:
    """Group users by their processing state."""
    requested_users = []
    pending_users = []

    for user in offering_users:
        if user.state == OfferingUserState.REQUESTED:
            requested_users.append(user)
        elif user.state in {
            OfferingUserState.CREATING,
            OfferingUserState.PENDING_ACCOUNT_LINKING,
            OfferingUserState.PENDING_ADDITIONAL_VALIDATION,
            OfferingUserState.ERROR_CREATING,
        }:
            pending_users.append(user)

    return requested_users, pending_users


def _process_requested_users(
    users: list[OfferingUser],
    username_management_backend: AbstractUsernameManagementBackend,
    waldur_rest_client: AuthenticatedClient,
    offering: structures.Offering,
) -> bool:
    """Process users in REQUESTED state."""
    logger.info(
        "Generating usernames for %d requested offering users in offering %s",
        len(users),
        offering.uuid,
    )

    changed = False
    for user in users:
        try:
            logger.info(
                "Setting offering user %s (%s) state to CREATING",
                user.user_email,
                user.uuid,
            )
            marketplace_offering_users_begin_creating.sync_detailed(
                uuid=present(user.uuid, "offering_user.uuid"), client=waldur_rest_client
            )

            if _update_user_username(user, username_management_backend, waldur_rest_client):
                changed = True

        except backend_exceptions.OfferingUserAccountLinkingRequiredError as e:
            _handle_account_linking_error(user, e, waldur_rest_client)
        except backend_exceptions.OfferingUserAdditionalValidationRequiredError as e:
            _handle_validation_error(user, e, waldur_rest_client)
        except Exception as e:
            if isinstance(e, backend_exceptions.BackendError):
                _set_error_creating(user, waldur_rest_client)
            logger.error(
                "Failed to generate username for offering user %s (%s): %s",
                user.user_email,
                user.username,
                e,
            )

    return changed


def _process_pending_users(
    users: list[OfferingUser],
    username_management_backend: AbstractUsernameManagementBackend,
    waldur_rest_client: AuthenticatedClient,
) -> bool:
    """Process users in pending states."""
    logger.info("Processing %d pending offering users", len(users))

    changed = False
    for user in users:
        try:
            logger.info(
                "Checking username for offering user %s (%s)",
                user.user_email,
                user.uuid,
            )

            # ERROR_CREATING users need to be moved back to CREATING before retry
            if user.state == OfferingUserState.ERROR_CREATING:
                logger.info(
                    "Re-creating offering user %s (%s) from ERROR_CREATING state",
                    user.user_email,
                    user.uuid,
                )
                marketplace_offering_users_begin_creating.sync_detailed(
                    uuid=present(user.uuid, "offering_user.uuid"), client=waldur_rest_client
                )

            if _update_user_username(user, username_management_backend, waldur_rest_client):
                changed = True

        except backend_exceptions.OfferingUserAccountLinkingRequiredError as e:
            if user.state == OfferingUserState.PENDING_ACCOUNT_LINKING:
                logger.info("Backend account is still in the pending account linking state")
            else:
                _handle_account_linking_error(user, e, waldur_rest_client)
        except backend_exceptions.OfferingUserAdditionalValidationRequiredError as e:
            if user.state == OfferingUserState.PENDING_ADDITIONAL_VALIDATION:
                logger.info("Backend account is still in the pending validation state")
            else:
                _handle_validation_error(user, e, waldur_rest_client)
        except Exception as e:
            if isinstance(e, backend_exceptions.BackendError) and user.state in {
                OfferingUserState.CREATING,
                OfferingUserState.ERROR_CREATING,
            }:
                _set_error_creating(user, waldur_rest_client)
            logger.error(
                "Failed to generate username for offering user %s (%s): %s",
                user.user_email,
                user.username,
                e,
            )

    return changed


def _update_user_username(
    offering_user: OfferingUser,
    username_management_backend: AbstractUsernameManagementBackend,
    waldur_rest_client: AuthenticatedClient,
) -> bool:
    """Update username for a single offering user."""
    username = username_management_backend.get_or_create_username(offering_user)
    if not username:
        return False

    logger.info(
        "Updating username for offering user %s (%s) to %s",
        offering_user.user_email,
        offering_user.uuid,
        username,
    )

    # For PENDING users: transition to OK and clear comments first
    if offering_user.state in {
        OfferingUserState.PENDING_ACCOUNT_LINKING,
        OfferingUserState.PENDING_ADDITIONAL_VALIDATION,
    }:
        logger.info("Setting offering user state to OK via set_validation_complete")
        marketplace_offering_users_set_validation_complete.sync_detailed(
            uuid=present(offering_user.uuid, "offering_user.uuid"), client=waldur_rest_client
        )

    # Update local object and set username via API
    # For CREATING/ERROR_CREATING users, Mastermind auto-transitions to OK on save()
    offering_user.username = username
    payload = PatchedOfferingUserRequest(username=username)
    marketplace_offering_users_partial_update.sync(
        uuid=present(offering_user.uuid, "offering_user.uuid"),
        client=waldur_rest_client,
        body=payload,
    )

    return True


def _set_error_creating(
    user: OfferingUser,
    waldur_rest_client: AuthenticatedClient,
) -> None:
    """Set offering user state to ERROR_CREATING after a backend failure."""
    try:
        logger.info(
            "Setting offering user %s (%s) state to ERROR_CREATING",
            user.user_email,
            user.uuid,
        )
        marketplace_offering_users_set_error_creating.sync_detailed(
            uuid=present(user.uuid, "offering_user.uuid"), client=waldur_rest_client
        )
    except Exception:
        logger.warning(
            "Failed to set ERROR_CREATING for offering user %s (%s)",
            user.user_email,
            user.uuid,
        )


def _handle_account_linking_error(
    user: OfferingUser,
    error: backend_exceptions.OfferingUserAccountLinkingRequiredError,
    waldur_rest_client: AuthenticatedClient,
) -> None:
    """Handle account linking required error."""
    logger.warning(
        "Offering user %s (%s) requires user linking: %s",
        user.user_email,
        user.uuid,
        error,
    )

    # Waldur refuses a null comment_url, so without one the field is left out.
    payload = OfferingUserStateTransitionRequest(
        comment=str(error), comment_url=error.comment_url or UNSET
    )
    marketplace_offering_users_set_pending_account_linking.sync_detailed(
        uuid=present(user.uuid, "offering_user.uuid"), client=waldur_rest_client, body=payload
    )


def _handle_validation_error(
    user: OfferingUser,
    error: backend_exceptions.OfferingUserAdditionalValidationRequiredError,
    waldur_rest_client: AuthenticatedClient,
) -> None:
    """Handle additional validation required error."""
    logger.warning(
        "Offering user %s (%s) requires additional validation: %s",
        user.user_email,
        user.uuid,
        error,
    )

    # Waldur refuses a null comment_url, so without one the field is left out.
    payload = OfferingUserStateTransitionRequest(
        comment=str(error), comment_url=error.comment_url or UNSET
    )
    marketplace_offering_users_set_pending_additional_validation.sync_detailed(
        uuid=present(user.uuid, "offering_user.uuid"), client=waldur_rest_client, body=payload
    )


def sync_offering_users() -> None:
    """Process offering users for all configured offerings.

    This function retrieves offering users from Waldur and processes them
    according to the configured username management backend. It handles
    username generation and state transitions for offering users
    based on the backend's capabilities.
    """
    configuration = init_configuration()
    for offering in configuration.waldur_offerings:
        logger.info("Processing offering users for %s", offering.name)

        waldur_rest_client = get_client_for_offering(
            offering, configuration.waldur_user_agent, configuration.global_proxy
        )
        offering_users = marketplace_offering_users_list.sync_all(
            client=waldur_rest_client,
            offering_uuid=[offering.api_uuid],
            is_restricted=False,
        )
        update_offering_users(offering, waldur_rest_client, offering_users)


def sync_waldur_resource_limits(
    resource_backend: BaseBackend,
    waldur_rest_client: AuthenticatedClient,
    waldur_resource: WaldurResource,
) -> None:
    """Syncs resource limits between Waldur and the backend.

    The method is shared between utils and processors.
    """
    logger.info(
        "Syncing resource limits for resource %s (%s)",
        waldur_resource.name,
        waldur_resource.backend_id,
    )

    backend_limits = resource_backend.get_resource_limits(
        present(waldur_resource.backend_id, "resource.backend_id")
    )

    if not backend_limits:
        logger.warning("No limits found in the backend")
        return

    waldur_limits = waldur_resource.limits
    if (
        not isinstance(waldur_limits, Unset)
        and waldur_limits.additional_properties == backend_limits
    ):
        logger.info("The limits are already in sync (%s), skipping", backend_limits)
        return

    # For now, we report all the limits
    logger.info("Changing resource limits from %s to %s", waldur_resource.limits, backend_limits)

    marketplace_provider_resources_set_limits.sync(
        uuid=present(waldur_resource.uuid, "resource.uuid"),
        client=waldur_rest_client,
        body=ResourceSetLimitsRequest(
            limits=ResourceSetLimitsRequestLimits.from_dict(backend_limits),
        ),
    )


def sync_resource_limits() -> None:
    """Report resource limits for the existing resources to Waldur."""
    configuration = init_configuration()
    for offering in configuration.waldur_offerings:
        logger.info(
            "Processing resource limits for offering %s, backend plugin is %s",
            offering.name,
            offering.membership_sync_backend,
        )
        backend, _ = get_backend_for_offering(offering, "membership_sync_backend")
        logger.info("Using class %s as a backend", backend.__class__.__name__)
        waldur_rest_client = get_client_for_offering(
            offering, configuration.waldur_user_agent, configuration.global_proxy
        )
        resources = marketplace_provider_resources_list.sync_all(
            client=waldur_rest_client,
            offering_uuid=[offering.api_uuid],
            state=[ResourceState.OK, ResourceState.ERRED],
        )

        waldur_resources = [resource for resource in resources if resource.backend_id]
        logger.info("Processing limits for %s resource(s)", len(waldur_resources))
        for waldur_resource in waldur_resources:
            try:
                backend.sync_resource_limits(waldur_resource, waldur_rest_client)
            except (BackendError, UnexpectedStatus, TimeoutException) as e:
                logger.error(
                    "Failed to sync resource limits for %s, reason: %s", waldur_resource.name, e
                )


def setup_log_shippers(
    configuration: structures.WaldurAgentConfiguration,
) -> None:
    """Set up log buffering using the global log_shipping configuration.

    Only initialises the buffer — shippers are created later via ensure_log_shipper()
    after AgentIdentity is registered in Waldur and agent_identity_uuid is known.

    Args:
        configuration: Loaded agent configuration
    """
    ls_cfg = configuration.log_shipping
    if not ls_cfg.enabled:
        return

    setup_log_buffering(
        max_size_bytes=ls_cfg.buffer_size_mb * 1024 * 1024,
        log_level=ls_cfg.log_level,
    )
    logger.info(
        "Log buffering enabled (buffer=%d MB, level=%s)", ls_cfg.buffer_size_mb, ls_cfg.log_level
    )


def ensure_log_shipper(
    offering: structures.Offering,
    agent_identity_uuid: str,
    log_shipping_config: structures.LogShippingConfig,
) -> None:
    """Idempotently create and start a LogShipper for the given agent identity.

    Call this after AgentIdentity is registered in Waldur so agent_identity_uuid is known.
    Subsequent calls with the same agent_identity_uuid are no-ops.

    Args:
        offering: offering configuration (provides api_url and credentials)
        agent_identity_uuid: UUID of the registered AgentIdentity
        log_shipping_config: global log shipping configuration
    """
    ls_cfg = log_shipping_config
    if not ls_cfg.enabled:
        return

    manager = get_log_shipping_manager()
    if agent_identity_uuid in manager.shippers:
        return  # shipper already running for this agent

    buffer = get_log_buffer_manager().get_buffer()
    if buffer is None:
        logger.warning("Log buffer not available for agent %s, skipping", agent_identity_uuid)
        return

    shipper = LogShipper(
        buffer=buffer,
        api_url=offering.api_url,
        api_token=offering.api_token,
        agent_identity_uuid=agent_identity_uuid,
        auth=OfferingAuth(offering),
        ship_interval=ls_cfg.ship_interval_seconds,
    )
    shipper.start()
    manager.add_shipper(agent_identity_uuid, shipper)
    logger.info(
        "Log shipper started for agent %s (interval=%ds)",
        agent_identity_uuid,
        ls_cfg.ship_interval_seconds,
    )


def teardown_log_shippers() -> None:
    """Stop all log shippers and flush remaining buffered entries."""
    manager = get_log_shipping_manager()
    count = len(manager.shippers)
    manager.stop_all()
    if count:
        logger.info("Log shippers stopped: %d shipper(s) shut down", count)


def get_all_paginated(api_function, client, **kwargs) -> list:  # noqa: ANN001, ANN003
    """Get all items from a paginated API endpoint.

    Args:
        api_function: The API function to call
            (e.g., marketplace_provider_resources_list.sync_detailed)
        client: The authenticated client
        **kwargs: Additional parameters to pass to the API function

    Returns:
        List of all items from all pages
    """
    all_items: list = []
    page = 1
    page_size = 100  # Default page size

    while True:
        response = api_function(client=client, page=page, page_size=page_size, **kwargs)

        items = response.parsed if hasattr(response, "parsed") and response.parsed else []

        if not items:
            break

        all_items.extend(items)

        # If we got fewer items than page_size, we're at the last page
        if len(items) < page_size:
            break

        page += 1

    return all_items


def bind_waldur_client(backend, waldur_rest_client: AuthenticatedClient) -> None:  # noqa: ANN001
    """Hand a backend that asks for it (``wants_waldur_client``) the Waldur client."""
    if getattr(backend, "wants_waldur_client", False) is True:
        backend.bind_waldur_client(waldur_rest_client)


def resource_uuid_kwargs(backend, resource: object) -> dict:  # noqa: ANN001
    """``{"resource_uuid": ...}`` for a backend that takes it (``takes_resource_uuid``).

    Empty for every other backend, which keeps the signature it was written against,
    and when the resource carries no UUID.
    """
    if getattr(backend, "takes_resource_uuid", False) is not True:
        return {}
    value = getattr(resource, "uuid", None)
    if not value:
        return {}
    return {"resource_uuid": str(getattr(value, "hex", value))}


def provision_resource_api_keys(
    waldur_rest_client: AuthenticatedClient,
    resource_uuid: str,
    resource_backend_id: str,
    backend,  # noqa: ANN001 - BaseBackend would be a circular import
    count: int = DEFAULT_RESOURCE_KEY_COUNT,
) -> None:
    """Generate keys in the backend and report each to Waldur (encrypted).

    The agent owns generation: it applies each key to the backend first, then
    pushes the value so Waldur only ever stores a live key.
    """
    # Provisioning is also the path an interrupted create comes back through: the
    # user survives with whatever keys the earlier attempt applied, and adopting it
    # would carry them into a live resource with no row in Waldur to rotate them by.
    # Cleared before minting, so the fresh pairs are never candidates for it.
    known_client_ids = _known_client_ids(waldur_rest_client, resource_uuid)
    if known_client_ids is not None:
        try:
            backend.prune_unknown_resource_keys(resource_backend_id, known_client_ids)
        except Exception as exc:
            # Clearing residue is hygiene; minting is what this function is for. The
            # caller swallows everything raised here, so letting a prune failure
            # through ends with a provisioned resource holding no keys and an order
            # marked done -- and there is no add command to recover with.
            logger.warning(
                "Could not clear the stale keys of resource %s, minting anyway: %s",
                resource_uuid,
                exc,
            )

    # The count is a target for the resource, not an amount to add. The prune above
    # keeps every key Waldur already holds, so minting a full set on top of one
    # would leave a re-processed create order with four live keys against a target
    # of two. An unknown set (None) still mints the full count: it cannot be told apart
    # from "Waldur holds none", and there is no add command to make up a shortfall.
    missing = max(0, count - len(known_client_ids or []))

    for key in backend.generate_resource_keys(resource_backend_id, count=missing):
        marketplace_resource_api_keys_report_created.sync(
            client=waldur_rest_client,
            body=ResourceApiKeyReportCreatedRequest(
                resource=resource_uuid,
                client_id=key["client_id"],
                api_key=key["api_key"],
            ),
        )


def _known_client_ids(
    waldur_rest_client: AuthenticatedClient, resource_uuid: str
) -> list[str] | None:
    """List every client_id Waldur holds for a resource, or None if it cannot.

    Feeds the backend's orphan pruning. None means "unknown", which the backends
    treat as "prune nothing" — a listing failure must not be read as "Waldur holds
    no keys" and take out every credential the resource has.
    """
    try:
        keys = marketplace_resource_api_keys_list.sync_all(
            client=waldur_rest_client, resource_uuid=resource_uuid
        )
    except Exception as exc:
        logger.warning("Could not list the API keys of resource %s: %s", resource_uuid, exc)
        return None

    client_ids = [key.client_id for key in keys if key.client_id]
    if len(client_ids) != len(keys):
        # A row whose client_id has not landed yet is still a key Waldur holds.
        # Dropping it presents the set as complete when it is not, and the backends
        # prune everything outside what they are given.
        logger.warning(
            "Resource %s has %d API key row(s) with no client_id; treating the "
            "known set as unknown so nothing is pruned",
            resource_uuid,
            len(keys) - len(client_ids),
        )
        return None
    # An empty listing is not proof that the resource has no keys — a filter
    # mismatch or a scoping change produces the same 200. Only a complete,
    # non-empty listing is safe to prune against.
    return client_ids or None


def _set_key_body(result: str | dict) -> ResourceApiKeySetKeyRequest:
    """Build the report body from whichever shape the backend returned.

    A backend whose public identifier rotates with the secret (an S3 access key)
    returns both halves; one with a stable client_id (an Envoy Secret slot) returns
    just the secret. Anything else is a plugin bug, and raising here puts it on the
    error path rather than letting a malformed body reach Waldur.
    """
    if isinstance(result, dict):
        missing = sorted({"api_key", "client_id"} - set(result))
        if missing:
            msg = f"rotate_resource_key returned a dict missing {missing}"
            raise ValueError(msg)
        return ResourceApiKeySetKeyRequest(
            api_key=result["api_key"], client_id=result["client_id"]
        )
    if not isinstance(result, str) or not result:
        msg = (
            "rotate_resource_key returned "
            f"{type(result).__name__}, expected a non-empty str or a dict"
        )
        raise ValueError(msg)
    return ResourceApiKeySetKeyRequest(api_key=result)


def rotate_resource_api_key(
    waldur_rest_client: AuthenticatedClient,
    api_key_uuid: str,
    client_id: str,
    backend,  # noqa: ANN001
    resource_backend_id: str,
    resource_uuid: str | None = None,
    expose_backend_error_details: bool = True,
    key_settings: dict | None = None,
) -> bool:
    """Rotate one key in the backend, then report the new value to Waldur.

    Returns whether the new value reached Waldur; a failure is reported as
    ``set_erred`` instead.

    A backend whose public identifier rotates together with the secret (an S3
    access key) returns both halves as a dict; one with a stable client_id (an
    Envoy Secret slot) returns just the new secret.

    When ``resource_uuid`` is given, the resource's known client_ids travel with the
    rotation so a backend can drop keys Waldur never learned about — the residue of
    an earlier rotation whose reply was lost.

    ``key_settings`` (``limits`` and ``allowed_models``, and ``resource_limits`` when
    Waldur's resource was read) is passed on to the backend as keyword arguments when
    given. Only a backend with the per-key lifecycle takes
    them, to mint a lost key back with its own settings; the others keep the
    signature they always had, so the caller leaves it out for them.
    """
    known = (
        _known_client_ids(waldur_rest_client, resource_uuid)
        if resource_uuid is not None
        else None
    )
    try:
        # The new secret is not bound to a name in this frame, which the sweep's log
        # line reports on if both reports below fail. The frames below it still hold
        # it; turning off APM's local-variable capture is what keeps it out.
        # The report is inside the try on purpose. Outside it, a failed set_key left
        # the row Updating with modified unadvanced, which is exactly what the
        # reconciliation sweep selects — so every tick re-minted a live key and threw
        # the previous one away. Mastermind refuses set_erred from OK, so a late erred
        # after a set_key that did land is rejected rather than flipping a healthy key.
        marketplace_resource_api_keys_set_key.sync(
            uuid=api_key_uuid,
            client=waldur_rest_client,
            body=_set_key_body(
                backend.rotate_resource_key(
                    client_id,
                    resource_backend_id,
                    known_client_ids=known,
                    **(key_settings or {}),
                )
            ),
        )
    except Exception as exc:
        logger.error("Failed to rotate API key %s: %s", client_id, exc)
        error_message, _ = format_waldur_error_details(exc, expose_backend_error_details)
        marketplace_resource_api_keys_set_erred.sync(
            uuid=api_key_uuid,
            client=waldur_rest_client,
            body=ResourceApiKeySetErredRequest(error_message=error_message),
        )
        return False
    return True
