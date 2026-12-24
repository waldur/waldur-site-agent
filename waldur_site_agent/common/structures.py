"""Common structures and data classes for the Waldur Site Agent.

This module defines the core data structures used throughout the agent:
- Configuration data classes for offerings and agent settings
- Enumerations for agent operational modes
- Structured representations of Waldur integration configuration

These structures provide type safety and clear interfaces for configuration
management across different agent components and backend plugins.
"""

from __future__ import annotations

# Import after to avoid circular imports
import logging
import zoneinfo
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Literal
from uuid import UUID

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    HttpUrl,
    PrivateAttr,
    ValidationError,
    field_validator,
    model_validator,
)

logger = logging.getLogger(__name__)


class AccountingType(Enum):
    """Enumeration of component accounting types."""

    USAGE = "usage"
    LIMIT = "limit"
    ONE_TIME = "one"


class LogShippingConfig(BaseModel):
    """Configuration for shipping agent logs to Waldur Mastermind.

    When enabled, the agent periodically POSTs batches of its own log entries
    to the Waldur API so operators can inspect them without SSH access.
    All fields are optional — the feature is off by default.
    """

    enabled: bool = Field(default=False, description="Enable log shipping to Waldur")
    ship_interval_seconds: int = Field(
        default=60, ge=10, description="Interval between shipments in seconds"
    )
    buffer_size_mb: int = Field(
        default=1, ge=1, description="Maximum in-memory buffer size in megabytes"
    )
    log_level: str = Field(
        default="WARNING",
        description="Minimum log level to ship (DEBUG, INFO, WARNING, ERROR, CRITICAL)",
    )


class BackendComponent(BaseModel):
    """Configuration for a single backend component (e.g., CPU, memory, storage).

    Components define how Waldur marketplace offerings map to backend resources
    and how usage/limits are calculated and reported.

    Plugin-specific fields can be added dynamically and will be preserved.
    """

    model_config = ConfigDict(extra="allow")

    # Core fields (required by all backends)
    measured_unit: str = Field(..., description="Unit of measurement (e.g., 'Hours', 'GB')")
    unit_factor: float = Field(default=1.0, description="Factor for conversion to backend units")
    unit_factor_reporting: float | None = Field(
        default=None,
        description="Factor for unit conversion in reporting mode. "
        "Falls back to unit_factor if not set.",
    )
    decimal_places: int = Field(
        default=0,
        ge=0,
        description="Decimal places the backend can hold for a limit, after unit_factor; "
        "a more precise limit is floored and logged. 0 means integers.",
    )
    usage_rounding: str = Field(
        default="nearest",
        description="How reported usage is rounded to the two decimals Waldur stores: "
        "'nearest', or 'up' so that any usage bills at least 0.01.",
    )
    accounting_type: AccountingType = Field(..., description="Component accounting type")
    label: str = Field(..., description="Human-readable label for display")
    limit: float | None = Field(default=None, description="Component limit value")

    @field_validator("usage_rounding", mode="before")
    @classmethod
    def validate_usage_rounding(cls, v: object) -> str:
        """Fall back to ``nearest``, with a warning, for a value it is not.

        The setting can come from Waldur, which stores whatever an offering manager
        writes there. Refusing it would stop the agent, and every other offering it
        serves with it; rounding to nearest is what the agent did before the setting.
        """
        value = str(v).strip().lower() if v is not None else "nearest"
        if value not in ("nearest", "up"):
            logger.warning(
                "usage_rounding %r is neither 'nearest' nor 'up'; rounding to nearest", v
            )
            return "nearest"
        return value

    # Optional Waldur offering component fields (passed through to OfferingComponentRequest)
    description: str | None = Field(default=None, description="Description of the component")
    min_value: int | None = Field(default=None, description="Minimum allowed value")
    max_value: int | None = Field(default=None, description="Maximum allowed value")
    max_available_limit: int | None = Field(default=None, description="Maximum available limit")
    default_limit: int | None = Field(default=None, description="Default limit value")
    limit_period: str | None = Field(
        default=None, description="Limit period: annual, month, quarterly, total"
    )
    article_code: str | None = Field(default=None, description="Article code for billing")
    is_boolean: bool | None = Field(default=None, description="Whether the component is boolean")
    is_prepaid: bool | None = Field(default=None, description="Whether the component is prepaid")
    min_prepaid_duration: int | None = Field(
        default=None, description="Minimum prepaid duration in months"
    )
    max_prepaid_duration: int | None = Field(
        default=None, description="Maximum prepaid duration in months"
    )
    prepaid_duration_step: int | None = Field(
        default=None, description="Step size in months for initial prepaid duration"
    )
    min_renewal_duration: int | None = Field(
        default=None, description="Minimum renewal duration in months"
    )
    max_renewal_duration: int | None = Field(
        default=None, description="Maximum renewal duration in months"
    )
    renewal_duration_step: int | None = Field(
        default=None, description="Step size in months for renewal duration"
    )

    def to_dict(self) -> dict[str, Any]:
        """Convert to dictionary for backward compatibility with BaseBackend."""
        # Use mode='json' to automatically serialize enums to their values
        return self.model_dump(exclude_unset=True, mode="json")


def normalize_backend_components(
    components: dict[str, Any],
) -> dict[str, dict[str, Any]]:
    """Normalize backend components to plain dicts for BaseBackend compatibility.

    Accepts ``BackendComponent`` instances, other pydantic models, or dicts (e.g.
    from ``model_copy``) and returns a ``name -> dict`` mapping.
    """
    result: dict[str, dict[str, Any]] = {}
    for name, component in components.items():
        if isinstance(component, BackendComponent):
            result[name] = component.to_dict()
        elif isinstance(component, BaseModel):
            result[name] = component.model_dump()
        elif isinstance(component, dict):
            result[name] = component
        else:
            result[name] = dict(component)
    return result


class Offering(BaseModel):
    """Configuration structure for a Waldur marketplace offering.

    This model represents a single offering configuration from the agent's
    YAML configuration file. Each offering defines how the agent connects to
    Waldur and which backends to use for different operations.

    Attributes:
        name: Human-readable name for the offering
        waldur_api_url: Base URL for the Waldur API endpoint
        waldur_api_token: Authentication token for Waldur API access
        waldur_offering_uuid: Unique identifier of the offering in Waldur
        backend_type: Legacy backend type identifier (deprecated)
        backend_settings: Backend-specific configuration parameters
        backend_components: Component definitions for the offering
        websocket_use_tls: Whether to use TLS for websocket connections
        stomp_enabled: Whether STOMP event processing is enabled
        order_processing_backend: Backend name for order processing operations
        membership_sync_backend: Backend name for membership synchronization
        reporting_backend: Backend name for usage reporting
        username_management_backend: Backend name for username management
        preserve_unmanaged_backend_users: Keep backend users who were never offering users
    """

    name: str = Field(..., description="Human-readable name for the offering")
    configuration_source: Literal["local", "waldur"] = Field(
        default="local",
        description="Where the offering's configuration comes from: this file (local) or "
        "Waldur (waldur), in which case the file holds only how to reach Waldur and secrets",
    )
    waldur_api_url: str = Field(..., description="Base URL for the Waldur API endpoint")
    # Credentials carry the same {"secret": True} marker as plugin settings
    # (plugin_schemas.SECRET, not imported here: the two modules import each other lazily).
    waldur_api_token: str = Field(
        default="",
        description="Authentication token for Waldur API",
        json_schema_extra={"secret": True},
    )
    waldur_offering_uuid: str = Field(..., description="UUID of the offering in Waldur")

    # OIDC authentication (used when waldur_api_token is blank)
    oidc_token_url: str | None = Field(default=None, description="OIDC token endpoint URL")
    oidc_client_id: str | None = Field(
        default=None, description="OIDC client ID for token requests"
    )
    oidc_client_secret: str | None = Field(
        default=None,
        description="OIDC client secret for obtaining access tokens",
        json_schema_extra={"secret": True},
    )

    # Backend configuration
    backend_type: str = Field(..., description="Backend type identifier")
    backend_settings: dict[str, Any] = Field(
        default_factory=dict, description="Backend-specific settings"
    )
    backend_components: dict[str, BackendComponent] = Field(
        default_factory=dict, description="Component definitions"
    )

    # Event processing
    websocket_use_tls: bool = Field(default=True, description="Use TLS for websocket connections")
    stomp_enabled: bool = Field(default=False, description="Enable STOMP event processing")
    stomp_membership_sync_enabled: bool | None = Field(
        default=None,
        description="Use STOMP for membership sync; defaults to stomp_enabled. "
        "Set to false to keep HTTP polling for membership sync even when stomp_enabled=true.",
    )
    stomp_ws_host: str | None = Field(default=None, description="STOMP WebSocket host")
    stomp_ws_port: int | None = Field(default=None, description="STOMP WebSocket port")
    stomp_ws_path: str | None = Field(default=None, description="STOMP WebSocket path")

    # Backend selection for different operations
    order_processing_backend: str | None = Field(
        default="", description="Backend for order processing"
    )
    membership_sync_backend: str | None = Field(
        default="", description="Backend for membership sync"
    )
    reporting_backend: str | None = Field(default="", description="Backend for usage reporting")
    username_management_backend: str = Field(
        default="base", description="Backend for username management"
    )

    # Additional settings
    resource_import_enabled: bool = Field(default=False, description="Enable resource import")
    username_reconciliation_enabled: bool = Field(
        default=False, description="Enable periodic username reconciliation from target backend"
    )
    preserve_unmanaged_backend_users: bool = Field(
        default=False,
        description=(
            "If False (default), membership sync removes any backend user who is not "
            "on the Waldur resource team. If True, users Waldur has ever known as "
            "offering users of this offering (any state, including DELETED and "
            "restricted) are removed once they leave the team; accounts Waldur has "
            "never seen are kept. Applies to local-username backends; ignored for "
            "identity-bridge / federation."
        ),
    )
    release_changes_enabled: bool = Field(
        default=False,
        description=(
            "Carry out release changes of the offering's resources. Takes effect only "
            "with an order-processing backend that supports them; the agent then "
            "reports the release_changes capability to Waldur, which lets "
            "customers move resources between releases."
        ),
    )
    verify_ssl: bool = Field(default=True, description="Verify SSL certificates")
    omit_anomalous_usage_components: bool = Field(
        default=False,
        description=(
            "If False (default), a decreasing component blocks the whole set_usage "
            "payload. If True, only the decreasing components are omitted and the "
            "rest are still reported. Use True for backends whose meters are "
            "independent (e.g. Waldur-to-Waldur)."
        ),
    )

    policy_settings: dict[str, Any] | None = Field(
        default=None,
        description="Periodic usage policy of the offering as Waldur describes it; "
        "informational, the agent does not apply it",
    )

    # Copied from the root-level global_proxy by the config loader, so every client
    # built from an offering -- including in event mode, where handlers only see the
    # offering -- goes through the configured proxy. Not an offering-level setting.
    _global_proxy: str = PrivateAttr(default="")
    # Version of the configuration Waldur served, for configuration_source: waldur.
    _configuration_version: str = PrivateAttr(default="")

    @property
    def global_proxy(self) -> str:
        """Proxy URL for Waldur API connections, from the root-level global_proxy."""
        return self._global_proxy

    @property
    def configuration_version(self) -> str:
        """Version of the configuration Waldur served; empty for a local configuration."""
        return self._configuration_version

    @model_validator(mode="after")
    def validate_auth_config(self) -> Offering:
        """Validate that either a static token or full OIDC config is provided."""
        has_token = bool(self.waldur_api_token)
        oidc_values = [self.oidc_token_url, self.oidc_client_id, self.oidc_client_secret]
        has_oidc = all(oidc_values)
        if any(oidc_values) and not has_oidc:
            msg = (
                "oidc_token_url, oidc_client_id and oidc_client_secret must be set "
                "together; only some of them are set"
            )
            raise ValueError(msg)
        if not has_token and not has_oidc:
            msg = (
                "Either waldur_api_token or all of oidc_token_url, "
                "oidc_client_id, oidc_client_secret must be set"
            )
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def validate_stomp_auth(self) -> Offering:
        """Reject STOMP event processing for offerings without a static token.

        RabbitMQ authenticates the STOMP session with the agent's static API
        token as the passcode. An OIDC-only offering has no such token, so the
        broker refuses the login and the offering would receive no events.
        """
        if self.stomp_enabled and not self.waldur_api_token:
            msg = (
                "stomp_enabled requires waldur_api_token: the STOMP session is "
                "authenticated with the static API token, which an OIDC-only offering "
                "does not have. Use polling mode or configure waldur_api_token."
            )
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def warn_on_orphaned_stomp_membership_sync(self) -> Offering:
        """Warn when membership sync is configured into a state where nothing runs it.

        stomp_membership_sync_enabled=True tells the polling agent that STOMP owns
        membership sync, so it skips HTTP polling.  But the STOMP consumers are
        started only when stomp_enabled is True, so with stomp_enabled=False no
        component performs membership sync at all and the offering silently stops
        syncing team members.
        """
        if self.stomp_membership_sync_enabled is True and not self.stomp_enabled:
            logger.warning(
                "MISCONFIGURATION for offering '%s': stomp_membership_sync_enabled=true "
                "but stomp_enabled=false. Membership sync will NOT run at all -- the "
                "polling agent skips it (it assumes STOMP owns it) and the STOMP "
                "consumers are never started (they require stomp_enabled=true). "
                "Team members will stop being synced to the backend. "
                "Fix: set stomp_enabled=true to use event-based membership sync, or "
                "remove stomp_membership_sync_enabled to fall back to HTTP polling.",
                self.name,
            )
        return self

    @field_validator("waldur_api_url")
    @classmethod
    def validate_api_url(cls, v: str) -> str:
        """Validate that waldur_api_url is a valid HTTP/HTTPS URL."""
        if not v.startswith(("http://", "https://")):
            msg = "waldur_api_url must start with http:// or https://"
            raise ValueError(msg)
        if not v.endswith("/"):
            v = v + "/"
        return v

    @field_validator("oidc_token_url")
    @classmethod
    def validate_oidc_token_url(cls, v: str | None) -> str | None:
        """Validate that oidc_token_url is a valid HTTP/HTTPS URL when set."""
        if v is not None and not v.startswith(("http://", "https://")):
            msg = "oidc_token_url must start with http:// or https://"
            raise ValueError(msg)
        return v

    @field_validator("backend_type")
    @classmethod
    def validate_backend_type(cls, v: str) -> str:
        """Convert backend_type to lowercase for consistency."""
        return v.lower()

    # Legacy properties for backward compatibility
    @property
    def api_url(self) -> str:
        """Legacy property for backward compatibility."""
        return self.waldur_api_url

    @property
    def api_token(self) -> str:
        """Legacy property for backward compatibility."""
        return self.waldur_api_token

    @property
    def uuid(self) -> str:
        """The offering's UUID as the configuration spells it, with or without dashes.

        For names, keys and logs: the agent identity in Waldur is named after it.
        Requests to Waldur take ``api_uuid``.
        """
        return self.waldur_offering_uuid

    @property
    def api_uuid(self) -> UUID:
        """The offering's UUID as the Waldur API client takes it.

        Raises:
            ValueError: If waldur_offering_uuid is not a UUID.
        """
        try:
            return UUID(self.waldur_offering_uuid)
        except ValueError as e:
            msg = (
                f"waldur_offering_uuid of offering {self.name} is not a UUID: "
                f"{self.waldur_offering_uuid!r}"
            )
            raise ValueError(msg) from e

    @property
    def backend_components_dict(self) -> dict[str, dict[str, Any]]:
        """Convert backend components to dictionary format for BaseBackend compatibility."""
        return normalize_backend_components(self.backend_components)


class AgentMode(Enum):
    """Enumeration of operational modes for the Waldur Site Agent.

    The agent can operate in different modes, each handling specific aspects
    of the integration between Waldur and backend systems:

    - ORDER_PROCESS: Fetches orders from Waldur and creates/updates backend resources
    - REPORT: Collects usage data from backends and reports to Waldur
    - MEMBERSHIP_SYNC: Synchronizes user memberships between Waldur and backends
    - EVENT_PROCESS: Handles event-based processing via STOMP
    """

    ORDER_PROCESS = "order_process"
    REPORT = "report"
    MEMBERSHIP_SYNC = "membership_sync"
    EVENT_PROCESS = "event_process"


class WaldurAgentConfiguration(BaseModel):
    """Complete configuration structure for the Waldur Site Agent.

    This model holds configuration data from YAML files plus runtime fields
    added programmatically from CLI arguments and system information.

    YAML Configuration Fields:
        offerings: List of offering configurations from config file
        sentry_dsn: Sentry DSN URL for error reporting (optional)
        elastic_apm_server_url: Elastic APM server URL (optional, enables APM if set)
        timezone: Timezone for billing period calculations
        global_proxy: Global proxy URL for all API connections (optional)

    Runtime Fields (added programmatically, not from YAML):
        waldur_site_agent_mode: Set via CLI argument (-m order_process)
        waldur_user_agent: Generated HTTP User-Agent string
        waldur_site_agent_version: Agent version from package metadata
        config_file_path: Path to the loaded configuration file
    """

    # YAML configuration fields (validated by Pydantic)
    offerings: list[Offering] = Field(
        default_factory=list, description="List of configured offerings"
    )
    sentry_dsn: str | None = Field(
        default=None, description="Sentry DSN for error reporting (URL)"
    )
    elastic_apm_server_url: str | None = Field(
        default=None, description="Elastic APM server URL (enables APM when set)"
    )
    timezone: str = Field(default="UTC", description="Timezone for billing calculations")
    global_proxy: str = Field(default="", description="Global proxy URL for API connections")
    log_level: str = Field(
        default="INFO",
        description="Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)",
    )
    reporting_periods: int = Field(
        default=2,
        ge=1,
        le=12,
        description="Number of billing periods to report (1=current, 2=current+previous)",
    )
    api_key_final_report_days: int = Field(
        default=3,
        ge=0,
        le=28,
        description=(
            "Days into a month during which each API key's usage for the previous month "
            "is reported once more (0=off)"
        ),
    )
    expose_backend_error_details: bool = Field(
        default=True,
        description=(
            "If True (default), the agent forwards exception messages and tracebacks "
            "to Waldur error details when marking objects as ERRED. "
            "If False, only the custom BackendError messages are exposed and tracebacks are kept "
            "in site-agent logs."
        ),
    )
    log_shipping: LogShippingConfig = Field(
        default_factory=LogShippingConfig,
        description="Configuration for shipping agent logs to Waldur",
    )

    # Runtime fields (set programmatically, not validated)
    waldur_site_agent_mode: str = ""
    waldur_user_agent: str = ""
    waldur_site_agent_version: str = ""
    config_file_path: str = ""

    @field_validator("sentry_dsn")
    @classmethod
    def validate_sentry_dsn(cls, v: str | None) -> str | None:
        """Validate that sentry_dsn is a valid URL when provided."""
        if v is None or v == "":
            return None
        # Use pydantic's URL validation
        try:
            HttpUrl(v)
            return v
        except ValidationError as e:
            msg = f"sentry_dsn must be a valid URL: {e}"
            raise ValueError(msg) from e

    @field_validator("elastic_apm_server_url")
    @classmethod
    def validate_elastic_apm_server_url(cls, v: str | None) -> str | None:
        """Validate that elastic_apm_server_url is a valid URL when provided."""
        if v is None or v == "":
            return None
        try:
            HttpUrl(v)
            return v
        except ValidationError as e:
            msg = f"elastic_apm_server_url must be a valid URL: {e}"
            raise ValueError(msg) from e

    @field_validator("log_level")
    @classmethod
    def validate_log_level(cls, v: str) -> str:
        """Validate that log_level is a valid logging level."""
        valid_levels = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
        v_upper = v.upper()
        if v_upper not in valid_levels:
            msg = f"log_level must be one of {valid_levels}, got '{v}'"
            raise ValueError(msg)
        return v_upper

    # Legacy property for backward compatibility
    @property
    def waldur_offerings(self) -> list[Offering]:
        """Legacy property for backward compatibility."""
        return self.offerings

    @field_validator("timezone")
    @classmethod
    def validate_timezone(cls, v: str) -> str:
        """Reject a timezone the billing period cannot be computed in.

        The croit backend's month boundary falls back to UTC on an unparseable
        value while the reporting processor's clock falls back to naive system
        local time. Near a month boundary those two disagree about which month it
        is, so an accepted typo files a whole period's usage against the wrong one.
        """
        try:
            zoneinfo.ZoneInfo(v)
        except Exception as exc:
            msg = f"Unknown timezone {v!r}: {exc}"
            raise ValueError(msg) from exc
        return v


def _strip_setting_whitespace(value: Any, path: str, trimmed: list[str]) -> Any:  # noqa: ANN401
    """The settings with surrounding whitespace trimmed from every string, at any depth.

    Records the dotted path of each string it changed in ``trimmed``.
    """
    if isinstance(value, str):
        stripped = value.strip()
        if stripped != value:
            trimmed.append(path)
        return stripped
    if isinstance(value, dict):
        return {
            key: _strip_setting_whitespace(item, f"{path}.{key}", trimmed)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [
            _strip_setting_whitespace(item, f"{path}[{index}]", trimmed)
            for index, item in enumerate(value)
        ]
    return value


def strip_backend_settings(offering_data: dict[str, Any]) -> None:
    """Trim surrounding whitespace from every string in the backend settings.

    Settings are pasted into Waldur's integration form or a YAML file, where a
    trailing space or newline is invisible. Kept, it ends up in a host name or a
    key and fails far from its cause: "https://s3.example.org " made every request
    fail to resolve the host "s3.example.org%20". No setting means anything by
    surrounding whitespace, secrets included. Each trimmed path is logged, never
    its value, so the source can be corrected.
    """
    settings = offering_data.get("backend_settings")
    if not isinstance(settings, dict):
        return
    trimmed: list[str] = []
    offering_data["backend_settings"] = _strip_setting_whitespace(
        settings, "backend_settings", trimmed
    )
    if trimmed:
        logger.warning(
            "Offering %s: trimmed surrounding whitespace from %s; correct it where the "
            "setting is configured",
            offering_data.get("name") or offering_data.get("waldur_offering_uuid"),
            ", ".join(trimmed),
        )


def parse_offering(offering_data: dict[str, Any]) -> Offering:
    """Validate one offering's raw configuration, with its plugins' schemas.

    Components become ``BackendComponent`` instances. Plugin schemas check the
    components and backend settings of every backend the offering uses; their
    problems are logged, never raised.
    """
    from waldur_site_agent.common import plugin_schemas  # noqa: PLC0415

    backend_names = plugin_schemas.offering_backend_names(offering_data)
    if "backend_components" in offering_data:
        components = {}
        for name, component_data in offering_data["backend_components"].items():
            validated_data = plugin_schemas.validate_component_for_backends(
                backend_names, name, component_data
            )
            components[name] = BackendComponent(**validated_data)
        offering_data["backend_components"] = components

    strip_backend_settings(offering_data)
    if "backend_settings" in offering_data:
        offering_data["backend_settings"] = plugin_schemas.validate_backend_settings_for_backends(
            backend_names, offering_data["backend_settings"]
        )

    return Offering(**offering_data)


class RootConfiguration(BaseModel):
    """Root configuration model for parsing YAML configuration files.

    This model represents the top-level structure of the YAML configuration
    and handles the transformation to WaldurAgentConfiguration.
    """

    # Root-level values can carry credentials (a proxy URL with user:password@);
    # keep them out of validation errors, which end up in logs and Sentry.
    model_config = ConfigDict(hide_input_in_errors=True)

    offerings: list[dict[str, Any]] = Field(..., description="Raw offering configurations")
    sentry_dsn: str | None = Field(
        default=None, description="Sentry DSN for error reporting (URL)"
    )
    elastic_apm_server_url: str | None = Field(
        default=None, description="Elastic APM server URL (enables APM when set)"
    )
    timezone: str = Field(default="UTC", description="Timezone for billing calculations")
    global_proxy: str = Field(default="", description="Global proxy URL for API connections")
    log_level: str = Field(
        default="INFO",
        description="Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)",
    )
    reporting_periods: int = Field(
        default=2,
        ge=1,
        le=12,
        description="Number of billing periods to report (1=current, 2=current+previous)",
    )
    api_key_final_report_days: int = Field(
        default=3,
        ge=0,
        le=28,
        description=(
            "Days into a month during which each API key's usage for the previous month "
            "is reported once more (0=off)"
        ),
    )
    expose_backend_error_details: bool = Field(
        default=True,
        description=(
            "If True (default), the agent forwards exception messages and tracebacks "
            "to Waldur error details when marking objects as ERRED (current behaviour). "
            "If False, only BackendError messages are exposed and tracebacks are kept "
            "in site-agent logs."
        ),
    )
    log_shipping: LogShippingConfig = Field(
        default_factory=LogShippingConfig,
        description="Configuration for shipping agent logs to Waldur",
    )

    @field_validator("global_proxy")
    @classmethod
    def validate_global_proxy(cls, v: str) -> str:
        """Accept only proxy schemes httpx can use; warn about https and the WebSocket."""
        if not v:
            return v
        # Imported here: the event-processing package imports stomp/websocket.
        from waldur_site_agent.event_processing.ws_proxy import (  # noqa: PLC0415
            SUPPORTED_PROXY_SCHEMES,
            redacted_proxy,
        )

        scheme = v.split("://", 1)[0].lower() if "://" in v else ""
        if scheme not in SUPPORTED_PROXY_SCHEMES:
            msg = (
                f"global_proxy {redacted_proxy(v) if scheme else '(no scheme)'} is not supported; "
                f"use one of: {', '.join(sorted(SUPPORTED_PROXY_SCHEMES))}"
            )
            raise ValueError(msg)
        if scheme == "https":
            logger.warning(
                "global_proxy %s is an https proxy: REST calls use it, but the event-mode "
                "STOMP WebSocket cannot and connects without it (http_proxy/https_proxy "
                "environment variables still apply). Use an http:// or socks5:// proxy "
                "to route the WebSocket too.",
                redacted_proxy(v),
            )
        return v

    @field_validator("sentry_dsn")
    @classmethod
    def validate_sentry_dsn(cls, v: str | None) -> str | None:
        """Validate that sentry_dsn is a valid URL when provided."""
        if v is None or v == "":
            return None
        # Use pydantic's URL validation
        try:
            HttpUrl(v)
            return v
        except ValidationError as e:
            msg = f"sentry_dsn must be a valid URL: {e}"
            raise ValueError(msg) from e

    @field_validator("elastic_apm_server_url")
    @classmethod
    def validate_elastic_apm_server_url(cls, v: str | None) -> str | None:
        """Validate that elastic_apm_server_url is a valid URL when provided."""
        if v is None or v == "":
            return None
        try:
            HttpUrl(v)
            return v
        except ValidationError as e:
            msg = f"elastic_apm_server_url must be a valid URL: {e}"
            raise ValueError(msg) from e

    @field_validator("log_level")
    @classmethod
    def validate_log_level(cls, v: str) -> str:
        """Validate that log_level is a valid logging level."""
        valid_levels = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
        v_upper = v.upper()
        if v_upper not in valid_levels:
            msg = f"log_level must be one of {valid_levels}, got '{v}'"
            raise ValueError(msg)
        return v_upper

    def to_agent_configuration(self, user_agent: str | None = None) -> WaldurAgentConfiguration:
        """Convert raw configuration to typed agent configuration.

        An offering with ``configuration_source: waldur`` is read from Waldur here,
        with its local secrets merged in, and then validated like a local one. Such a
        block may stand for a group of offerings selected by backend ID; it expands
        into one offering per offering Waldur serves for it.

        Args:
            user_agent: User-Agent for the requests that read configurations from Waldur
        """
        from waldur_site_agent.common import configuration_source  # noqa: PLC0415

        parsed_offerings = []
        # Per offering: its UUID, the block it came from, and whether that is a group.
        configured: list[tuple[str, str, bool]] = []
        for index, offering_data in enumerate(self.offerings):
            if offering_data.get("configuration_source") == configuration_source.SOURCE_WALDUR:
                offerings = configuration_source.load_block(
                    offering_data, index, self.global_proxy, user_agent
                )
            else:
                if configuration_source.is_group_block(offering_data):
                    msg = (
                        f"Offering block {index + 1} "
                        f"({configuration_source.block_label(offering_data)}) selects "
                        "offerings by backend ID, which only a block with "
                        "configuration_source: waldur can do: add it, or name one "
                        "offering with waldur_offering_uuid."
                    )
                    raise configuration_source.ConfigurationSourceError(msg)
                offering = parse_offering(offering_data)
                logger.info(
                    "Offering %s (%s): configuration source local",
                    offering.name,
                    offering.waldur_offering_uuid,
                )
                offerings = [offering]
            label = f"block {index + 1} ({configuration_source.block_label(offering_data)})"
            from_group = configuration_source.is_group_block(offering_data)
            for offering in offerings:
                offering._global_proxy = self.global_proxy
                parsed_offerings.append(offering)
                configured.append((offering.waldur_offering_uuid, label, from_group))
        configuration_source.check_duplicate_offerings(configured)

        return WaldurAgentConfiguration(
            offerings=parsed_offerings,
            sentry_dsn=self.sentry_dsn,
            elastic_apm_server_url=self.elastic_apm_server_url,
            timezone=self.timezone,
            global_proxy=self.global_proxy,
            log_level=self.log_level,
            reporting_periods=self.reporting_periods,
            api_key_final_report_days=self.api_key_final_report_days,
            expose_backend_error_details=self.expose_backend_error_details,
            log_shipping=self.log_shipping,
        )

    @field_validator("timezone")
    @classmethod
    def validate_timezone(cls, v: str) -> str:
        """Reject a timezone the billing period cannot be computed in.

        The croit backend's month boundary falls back to UTC on an unparseable
        value while the reporting processor's clock falls back to naive system
        local time. Near a month boundary those two disagree about which month it
        is, so an accepted typo files a whole period's usage against the wrong one.
        """
        try:
            zoneinfo.ZoneInfo(v)
        except Exception as exc:
            msg = f"Unknown timezone {v!r}: {exc}"
            raise ValueError(msg) from exc
        return v


class AccountType(Enum):
    """Enumeration of service account types for the Waldur Site Agent."""

    SERVICE_ACCOUNT = "service_account"
    COURSE_ACCOUNT = "course_account"


@dataclass
class UnifiedQueue:
    """Descriptor of a single unified consumer queue (``consumer_{uuid}``).

    Returned by ``AgentIdentityManager.register_queue()``. One queue per agent
    identity receives ALL observable object types; the object type of each
    message is carried in the payload, so routing happens per-message rather
    than per-queue (unlike the legacy per-object-type subscription queues).
    """

    queue_name: str
    rmq_username: str
    vhost: str
    observable_object_types: list[str] = field(default_factory=list)
    agent_identity_uuid: str = ""
