"""Plugin schema management for dynamic validation.

This module provides infrastructure for plugins to register their own
Pydantic models for validating plugin-specific configuration fields.
"""

from __future__ import annotations

from importlib.metadata import entry_points
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator
from pydantic.fields import FieldInfo

from waldur_site_agent.backend import logger
from waldur_site_agent.backend.quota import HomedirQuotaConfig

# Pass as ``json_schema_extra`` on every settings field that holds a credential:
# ``Field(..., description="...", json_schema_extra=SECRET)``. Parsing is unchanged;
# the marker reaches the field's JSON Schema as ``"secret": true``, which is how the
# plugin catalogue tells Waldur which settings must never be stored there.
SECRET: dict[str, Any] = {"secret": True}


# Pass as ``json_schema_extra`` on every non-secret settings field that decides
# - where the agent connects, and so where its credentials go (URLs, hosts,
#   ports, endpoints, proxies, TLS verification, kubeconfig contexts);
# - what it reads, writes, runs or installs, on its own host (file and directory
#   paths, binary paths, the execution mode, ownership and modes it sets as root,
#   templates it renders) or on customers' machines (cloud-init user data, SSH
#   keys, firewall rules, VM templates);
# - what access it grants (roles and role maps, groups and group templates, DNs
#   and OUs it writes under, UID/GID ranges, how users are matched, partitions).
# The marker reaches the JSON Schema as ``"sensitive": true``; the plugin
# catalogue lists these settings so Waldur can limit who may change them. A
# secret is marked ``SECRET`` only, never both.
SENSITIVE: dict[str, Any] = {"sensitive": True}

# A string that may not be empty, for settings where "" would silently mean
# something else than the value being unset (no TLS verification, binaries
# looked up on $PATH). Usable inside Optional[...] and Union[bool, ...].
NonEmptyStr = Annotated[str, Field(min_length=1)]


def is_secret_field(field_info: FieldInfo) -> bool:
    """Return True when a pydantic field carries the ``SECRET`` marker."""
    extra = field_info.json_schema_extra
    return isinstance(extra, dict) and extra.get("secret") is True


def is_sensitive_field(field_info: FieldInfo) -> bool:
    """Return True when a pydantic field carries the ``SENSITIVE`` marker."""
    extra = field_info.json_schema_extra
    return isinstance(extra, dict) and extra.get("sensitive") is True


class TargetComponentConfig(BaseModel):
    """Configuration for a single target component mapping.

    Used by plugins that need to convert Waldur-facing components
    to backend-facing components with a conversion factor.
    """

    model_config = ConfigDict(extra="forbid")

    factor: float = Field(
        default=1.0,
        gt=0,
        description="Conversion factor: target_value = source_value * factor",
    )
    decimal_places: int = Field(
        default=0,
        ge=0,
        description="Decimal places the backend can hold for this target component; "
        "a more precise limit is floored and logged. 0 means integers.",
    )


class PluginComponentSchema(BaseModel):
    """Base class for plugin-specific component field validation.

    Plugins should inherit from this class to define their component
    field validation schemas.
    """

    model_config = ConfigDict(extra="forbid")  # Plugin schemas should be explicit


def unset_by_default(schema: dict[str, Any]) -> None:
    """Leave ``"default": null`` out of a field that takes no null.

    Absent means unset; a form built from the schema would otherwise fill in a
    null that the same schema refuses.
    """
    schema.pop("default", None)


class CoreComponentSchema(BaseModel):
    """The component fields the agent core reads for every backend.

    Waldur holds them in an offering's agent configuration (``backend_components``)
    next to the plugin's own fields, and checks them against this schema, which
    the plugin catalogue exports as ``core_component_schema``. The fields of the
    offering component itself (unit, ``unit_factor``, limits) are Waldur's and
    are not listed. ``BackendComponent`` reads the same fields; the agent stays
    more lenient there, for configurations written before this schema.
    """

    # Absent means unset, so no field takes null: an error then names the
    # allowed range or values instead of "does not match any allowed form".
    model_config = ConfigDict(extra="allow")

    unit_factor_reporting: float = Field(  # ty: ignore[invalid-assignment]
        default=None,
        json_schema_extra=unset_by_default,
        gt=0,
        allow_inf_nan=False,
        description="Factor that converts measured usage into billed units; "
        "unit_factor when unset.",
    )
    decimal_places: int = Field(  # ty: ignore[invalid-assignment]
        default=None,
        json_schema_extra=unset_by_default,
        ge=0,
        description="Decimal places the backend can hold for a limit, after unit_factor.",
    )
    usage_rounding: Literal["nearest", "up"] = Field(  # ty: ignore[invalid-assignment]
        default=None,
        json_schema_extra=unset_by_default,
        description="How reported usage is rounded to the two decimals Waldur stores: "
        "'nearest', or 'up' so that any usage bills at least 0.01.",
    )


class PluginBackendSettingsSchema(BaseModel):
    """Base class for plugin-specific backend settings validation.

    Plugins should inherit from this class to define their backend
    settings validation schemas.
    """

    # Plugin schemas should be explicit. Validation errors are logged, and the
    # settings hold credentials, so an error never repeats the value it rejected.
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)


class CommonBackendSettingsSchema(PluginBackendSettingsSchema):
    """Backend settings the agent core reads for any backend.

    A strict plugin schema inherits these so an offering may set them without
    being reported as unknown keys.
    """

    customer_prefix: str | None = Field(
        default=None, description="Prefix for customer-level backend ids"
    )
    project_prefix: str | None = Field(
        default=None, description="Prefix for project-level backend ids"
    )
    allocation_prefix: str | None = Field(
        default=None, description="Prefix for resource (allocation) backend ids"
    )
    default_account: str | None = Field(
        default=None, description="Account new user associations are created under"
    )
    soft_delete: bool | None = Field(
        default=None,
        description="On termination, keep the backend resource and only remove its users",
    )
    check_backend_id_uniqueness: bool | None = Field(
        default=None, description="Check a new backend id against the offering's history"
    )
    check_all_offerings: bool | None = Field(
        default=None,
        description="Check backend id uniqueness against every offering, not only this one",
    )
    backend_id_max_retries: int | None = Field(
        default=None, ge=1, description="Attempts to find a unique backend id (default 50)"
    )
    periodic_limits: dict[str, Any] | None = Field(
        default=None, description="Periodic limits subscription (event mode)"
    )
    # Strict, as provisioning ignores a quoted or fractional number.
    api_keys_per_resource: int | None = Field(
        default=None,
        strict=True,
        ge=1,
        description=(
            "Number of API keys a new or restored resource starts with (default 2). Only "
            "for backends that manage API keys; ignored where users request their own keys"
        ),
    )


class HomedirSettingsSchema(CommonBackendSettingsSchema):
    """Backend settings for POSIX home directory management.

    These settings are consumed by core code — ``BaseBackend.create_user_homedirs``
    and the standalone ``create_homedirs_for_offering_users`` command — so they
    live here rather than in any one plugin. Any backend that declares
    ``supports_user_homedirs`` should inherit this schema so its configuration
    validates the same way. It extends ``CommonBackendSettingsSchema``: such a
    backend reads the core settings every backend does.
    """

    enable_user_homedir_account_creation: bool | None = Field(
        default=True, description="Create home directories for users", json_schema_extra=SENSITIVE
    )
    default_homedir_umask: str | None = Field(
        default="0077", description="Umask for created home directories",
        json_schema_extra=SENSITIVE,
    )
    homedir_base_path: str | None = Field(
        default=None,
        description=(
            "Base path for user home directories (e.g. '/cephfs/home'). "
            "When set, quota is applied to {homedir_base_path}/{username}. "
            "When unset, the path is looked up from the system passwd database."
        ),
        json_schema_extra=SENSITIVE,
    )
    homedir_quota: HomedirQuotaConfig | None = Field(
        default=None,
        description="Filesystem quota settings for user home directories",
    )

    @field_validator("default_homedir_umask")
    @classmethod
    def validate_umask(cls, v: str | None) -> str | None:
        """Validate that umask is a valid octal permission."""

        def _raise_umask_error(value: str) -> None:
            msg = f"Invalid umask range: {value}"
            raise ValueError(msg)

        if v is not None:
            try:
                # Try to parse as octal
                umask_value = int(v, 8)
                max_umask = 0o777
                if umask_value < 0 or umask_value > max_umask:
                    _raise_umask_error(v)
            except ValueError as e:
                msg = f"default_homedir_umask must be valid octal permissions (e.g., '0077'): {e}"
                raise ValueError(msg) from e
        return v


def get_plugin_component_schemas() -> dict[str, type[PluginComponentSchema]]:
    """Discover and load plugin component schemas via entry points.

    Returns:
        Dictionary mapping backend names to their component schema classes
    """
    schemas = {}

    try:
        for entry_point in entry_points(group="waldur_site_agent.component_schemas"):
            try:
                schema_class = entry_point.load()
                if issubclass(schema_class, PluginComponentSchema):
                    schemas[entry_point.name] = schema_class
                else:
                    logger.warning("%s schema is not a PluginComponentSchema", entry_point.name)
            except Exception as e:
                logger.warning("Failed to load component schema %s: %s", entry_point.name, e)
    except Exception as e:
        # No plugin schemas found or entry_points failed
        logger.debug("No plugin schemas found: %s", e)

    return schemas


def get_plugin_backend_settings_schemas() -> dict[str, type[PluginBackendSettingsSchema]]:
    """Discover and load plugin backend settings schemas via entry points.

    Returns:
        Dictionary mapping backend names to their settings schema classes
    """
    schemas = {}

    try:
        for entry_point in entry_points(group="waldur_site_agent.backend_settings_schemas"):
            try:
                schema_class = entry_point.load()
                if issubclass(schema_class, PluginBackendSettingsSchema):
                    schemas[entry_point.name] = schema_class
                else:
                    logger.warning(
                        "%s schema is not a PluginBackendSettingsSchema", entry_point.name
                    )
            except Exception as e:
                logger.warning("Failed to load backend settings schema %s: %s", entry_point.name, e)
    except Exception as e:
        # No plugin schemas found or entry_points failed
        logger.debug("No plugin schemas found: %s", e)

    return schemas


def _core_component_fields() -> set[str]:
    from waldur_site_agent.common.structures import BackendComponent  # noqa: PLC0415

    return set(BackendComponent.model_fields.keys())


def validate_component_with_plugin_schema(
    backend_type: str, component_name: str, component_data: dict[str, Any]
) -> dict[str, Any]:
    """Check a component's plugin fields against the backend's component schema.

    Problems are logged as warnings. The component data is returned exactly as
    written: the schema only reports, it never rewrites values.
    """
    return validate_component_for_backends([backend_type], component_name, component_data)


def validate_backend_settings_with_plugin_schema(
    backend_type: str, settings_data: dict[str, Any]
) -> dict[str, Any]:
    """Check backend settings against the backend's settings schema.

    Problems are logged as warnings. The settings are returned exactly as
    written: the schema only reports, it never rewrites values.
    """
    return validate_backend_settings_for_backends([backend_type], settings_data)


def offering_backend_names(offering_data: dict[str, Any]) -> list[str]:
    """Return every backend an offering uses: backend_type plus each role's backend.

    An offering can compose backends from different plugins (for example
    ``order_processing_backend: litellm`` with ``reporting_backend: litellm-usage``);
    each of them reads the same ``backend_settings``. Order is preserved and
    duplicates and empty values are dropped.
    """
    names: list[str] = []
    for key in (
        "backend_type",
        "order_processing_backend",
        "membership_sync_backend",
        "reporting_backend",
    ):
        value = offering_data.get(key) or ""
        name = str(value).lower()
        if name and name not in names:
            names.append(name)
    return names


def _forbids_extra(schema_class: type[BaseModel]) -> bool:
    return schema_class.model_config.get("extra") == "forbid"


def _check_against_schemas(
    kind: str,
    backend_names: list[str],
    data: dict[str, Any],
    schemas: dict[str, Any],
) -> None:
    """Log a warning for every problem the backends' schemas find in *data*.

    Each distinct schema class is checked once, even when several backends
    register it. A strict schema (``extra="forbid"``) is shown only the keys it
    declares whenever another backend shares the data, so keys that backend
    owns do not fail it; a key no schema declares is reported only when every
    backend in use has a strict schema — a backend without one may read any key.
    """
    names = [name for name in backend_names if name]
    by_class: dict[Any, list[str]] = {}
    for name in names:
        if name in schemas:
            by_class.setdefault(schemas[name], []).append(name)
    if not by_class:
        return

    # Someone else reads this data too: another schema, or a backend without one.
    sharing = len(by_class) > 1 or any(name not in schemas for name in names)
    for schema_class, class_names in by_class.items():
        label = ", ".join(class_names)
        if sharing and _forbids_extra(schema_class):
            subset = {k: v for k, v in data.items() if k in schema_class.model_fields}
        else:
            subset = dict(data)
        try:
            schema_class(**subset)
        except Exception as e:
            logger.warning("Plugin schema validation failed for %s %s: %s", label, kind, e)

    every_role_strict = all(name in schemas for name in names) and all(
        _forbids_extra(schema_class) for schema_class in by_class
    )
    if sharing and every_role_strict:
        known: set[str] = set()
        for schema_class in by_class:
            known.update(schema_class.model_fields)
        unknown = sorted(k for k in data if k not in known)
        if unknown:
            logger.warning(
                "Plugin schema validation failed for %s %s: unknown keys %s",
                ", ".join(n for v in by_class.values() for n in v),
                kind,
                ", ".join(unknown),
            )


def validate_backend_settings_for_backends(
    backend_names: list[str], settings_data: dict[str, Any]
) -> dict[str, Any]:
    """Check backend settings against the schema of every backend the offering uses.

    Problems are logged as warnings and the settings are returned exactly as
    written.
    """
    _check_against_schemas(
        "settings", backend_names, settings_data, get_plugin_backend_settings_schemas()
    )
    return settings_data


def validate_component_for_backends(
    backend_names: list[str], component_name: str, component_data: dict[str, Any]
) -> dict[str, Any]:
    """Check a component's plugin fields against every backend's component schema.

    Problems are logged as warnings and the component is returned exactly as
    written.
    """
    core_fields = _core_component_fields()
    plugin_fields = {k: v for k, v in component_data.items() if k not in core_fields}
    if plugin_fields:
        _check_against_schemas(
            f"component {component_name}",
            backend_names,
            plugin_fields,
            get_plugin_component_schemas(),
        )
    return component_data
