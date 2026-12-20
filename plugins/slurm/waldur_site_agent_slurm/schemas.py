"""SLURM plugin-specific Pydantic schemas for configuration validation.

This module defines validation schemas for SLURM-specific configuration fields
based on actual SLURM plugin usage patterns and the periodic limits functionality.
"""

from __future__ import annotations

from enum import Enum
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from waldur_site_agent.backend.software_catalog import SoftwareCatalogSettings
from waldur_site_agent.common.plugin_schemas import (
    SECRET,
    SENSITIVE,
    HomedirSettingsSchema,
    NonEmptyStr,
    PluginBackendSettingsSchema,
    PluginComponentSchema,
)

# Lustre stores project IDs as u32, and both lfs and the kernel reject
# 2**32 - 1 (INVALID_PROJID), so this is the largest usable project ID.
LUSTRE_MAX_PROJECT_ID = 2**32 - 2


class SlurmLimitType(Enum):
    """Enumeration of SLURM limit types for periodic limits."""

    GRP_TRES_MINS = "GrpTRESMins"
    MAX_TRES_MINS = "MaxTRESMins"
    GRP_TRES = "GrpTRES"


class ExecutionMode(str, Enum):
    """How the SLURM backend talks to the cluster.

    Inherits from ``str`` so the members compare equal to the raw YAML values
    ("cli"/"rest") and serialize transparently, while still giving callers a
    typed, exhaustive set of choices.
    """

    CLI = "cli"
    REST = "rest"


class UsageTresSource(str, Enum):
    """Which of a job's TRES its usage is billed on.

    ``requested`` is sacct's ReqTRES, ``allocated`` its AllocTRES. They differ
    when the scheduler hands a job more than it asked for (whole cores on SMT
    nodes, ``DefCpuPerGPU``, exclusive nodes), and only AllocTRES names the
    GPU type picked for a request that did not name one.
    """

    REQUESTED = "requested"
    ALLOCATED = "allocated"


class SlurmComponentSchema(PluginComponentSchema):
    """SLURM-specific component field validation.

    The SLURM plugin does not require any component-specific fields beyond
    those defined by ``PluginComponentSchema``. Periodic-limits parameters
    (``period_type``, ``carryover_enabled``, ``grace_ratio`` …) used to live
    here, but the agent never read them — they're authored on the Mastermind
    side as fields of ``SlurmPeriodicUsagePolicy`` and consumed by the
    policy engine. The diagnostic CLI fetches them from Mastermind's REST
    API for display.

    ``extra="allow"`` is kept so per-deployment custom keys don't error.
    """

    model_config = ConfigDict(extra="allow")


class PeriodicLimitsConfig(PluginBackendSettingsSchema):
    """Periodic-limits enablement settings (nested within ``backend_settings``).

    Only fields the agent actually reads at runtime live here:

    * ``enabled`` gates whether the agent subscribes to the
      ``RESOURCE_PERIODIC_LIMITS`` STOMP topic and runs
      ``apply_periodic_settings``.
    * ``emulator_mode`` / ``emulator_base_url`` switch ``apply_periodic_settings``
      between sacctmgr writes and the SLURM emulator's REST API.
    * ``limit_type`` is a fallback used when an inbound STOMP payload
      omits the explicit ``limit_type`` key.

    Policy parameters (grace ratio, carryover factor, billing weights, raw
    usage reset cadence, …) are authored on Mastermind's
    ``SlurmPeriodicUsagePolicy`` and arrive in the STOMP payload; the agent
    applies what it receives, it does not configure those locally.

    ``extra="allow"`` lets deployments that still carry the legacy fields in
    their YAML load without warning until they're cleaned up.
    """

    model_config = ConfigDict(extra="allow")

    enabled: bool = Field(default=False, description="Enable periodic limits functionality")

    emulator_mode: bool | None = Field(
        default=False, description="Use SLURM emulator for testing", json_schema_extra=SENSITIVE
    )
    emulator_base_url: str | None = Field(
        default=None, description="SLURM emulator API URL", json_schema_extra=SENSITIVE
    )

    limit_type: SlurmLimitType | None = Field(
        default=SlurmLimitType.GRP_TRES_MINS,
        description="Fallback SLURM limit type when the STOMP payload omits it",
    )


class QosManagementConfig(PluginBackendSettingsSchema):
    """QoS management configuration for per-account QoS creation."""

    model_config = ConfigDict(extra="allow")

    enabled: bool = Field(default=False, description="Enable per-account QoS creation")
    flags: str | None = Field(
        default="DenyOnLimit,NoDecay",
        description="QoS flags (e.g., 'DenyOnLimit,NoDecay')",
    )
    grp_tres: str | None = Field(
        default=None,
        description="Group TRES limits for the QoS (e.g., 'cpu=25600,node=100')",
    )
    max_jobs: int | None = Field(default=None, description="Maximum concurrent jobs per QoS")
    max_submit: int | None = Field(default=None, description="Maximum submitted jobs per QoS")
    max_wall: str | None = Field(
        default=None,
        description="Maximum wall time (minutes or D-HH:MM:SS)",
    )
    min_tres_per_job: str | None = Field(
        default=None,
        description="Minimum TRES per job (e.g., 'gres/gpu=1')",
    )
    additional_qos: list[str] | None = Field(
        default=None,
        description="Additional QoS names to attach to accounts (e.g., ['2cpu-single-host'])",
        json_schema_extra=SENSITIVE,
    )
    skip_qos_swap: bool = Field(
        default=False,
        description=(
            "When true, restore/pause/downscale do not overwrite the account QoS list "
            "(no sacctmgr `set qos=`). Pause/downscale use GrpSubmitJobs=0 instead; "
            "restore clears it with GrpSubmitJobs=-1. Same orthogonal lever as QoS "
            "enforcement. Opt-in: dedicated per-account QoS must not be replaced by "
            "qos_default/qos_paused/qos_downscaled. Default false keeps the classic "
            "QoS-swap pause/restore path."
        ),
    )
    apply_limits_to_qos: bool = Field(
        default=False,
        description=(
            "When true, write/read GrpTRESMins on the per-account QoS instead of the "
            "account association. Requires enabled and skip_qos_swap. Default false "
            "keeps allocation limits on the account."
        ),
    )


class LustreQuotaConfig(PluginBackendSettingsSchema):
    """Lustre filesystem quota configuration."""

    # Forbid unknown keys so a misspelt project_id_offset is reported instead of
    # silently leaving project IDs on the raw GID. The backend reads no other keys.
    model_config = ConfigDict(extra="forbid")

    mount_point: str = Field(
        default="/valhalla", description="Lustre mount point", json_schema_extra=SENSITIVE
    )
    block_softlimit: int | None = Field(
        default=None, description="Block soft limit in kilobytes"
    )
    block_hardlimit: int | None = Field(
        default=None, description="Block hard limit in kilobytes"
    )
    inode_softlimit: int | None = Field(default=None, description="Inode soft limit")
    inode_hardlimit: int | None = Field(default=None, description="Inode hard limit")
    project_id_offset: int = Field(
        default=0,
        ge=0,
        le=LUSTRE_MAX_PROJECT_ID,
        strict=True,
        description=(
            "Added to the project group's LDAP GID to form the Lustre project ID, "
            "so project directories stay clear of project IDs the site assigns "
            "elsewhere (e.g. home directories tagged by UID). Default 0 uses the GID."
        ),
    )


class ProjectDirectoryConfig(PluginBackendSettingsSchema):
    """Project directory creation and quota configuration.

    Strict: every key the backend reads is declared, and they decide what the
    agent creates, chowns and chmods as root.
    """

    model_config = ConfigDict(extra="forbid")

    enabled: bool = Field(
        default=False, description="Enable project directory creation", json_schema_extra=SENSITIVE
    )
    base_path: str = Field(
        default="/valhalla/projects",
        description="Base path for project directories",
        json_schema_extra=SENSITIVE,
    )
    owner: str = Field(
        default="nobody", description="Owner of the project directory", json_schema_extra=SENSITIVE
    )
    permissions: str = Field(
        default="770", description="Directory permissions (octal)", json_schema_extra=SENSITIVE
    )
    set_gid: bool = Field(
        default=True, description="Set the setgid bit on the directory", json_schema_extra=SENSITIVE
    )
    set_acl: bool = Field(
        default=True,
        description="Set POSIX ACLs for the project group",
        json_schema_extra=SENSITIVE,
    )
    group_owner_source: str = Field(
        default="project_id",
        description=(
            "Group the directory is given to: 'project_id' (the resource's backend id) or "
            "anything else to use group_name"
        ),
        json_schema_extra=SENSITIVE,
    )
    group_name: str | None = Field(
        default=None,
        description=(
            "Group the directory is given to when group_owner_source is not "
            "'project_id' (default: the resource's backend id)"
        ),
        json_schema_extra=SENSITIVE,
    )
    lustre_quota: LustreQuotaConfig | None = Field(
        default=None, description="Lustre quota settings"
    )


class SlurmLdapSettings(PluginBackendSettingsSchema):
    """The ``ldap`` block the SLURM backend hands to ``LdapClient``.

    Declared so the catalogue marks its endpoint and secret; the keys are those
    ``waldur_site_agent_ldap_client.LdapClient`` reads. Open, as the client is
    shared with the ldap plugins, which take further keys.
    """

    model_config = ConfigDict(extra="allow")

    uri: str = Field(
        ...,
        description="LDAP server URI (e.g. 'ldap://ldap.example.com')",
        json_schema_extra=SENSITIVE,
    )
    bind_dn: str = Field(..., description="DN to bind as", json_schema_extra=SENSITIVE)
    bind_password: str = Field(..., description="Password for bind_dn", json_schema_extra=SECRET)
    base_dn: str = Field(..., description="Base DN of the directory", json_schema_extra=SENSITIVE)
    use_starttls: bool | None = Field(
        default=False,
        description="Upgrade an ldap:// connection to TLS before the bind; ignored for ldaps://",
        json_schema_extra=SENSITIVE,
    )
    people_ou: str = Field(
        default="ou=People", description="OU of user entries", json_schema_extra=SENSITIVE
    )
    groups_ou: str = Field(
        default="ou=Groups", description="OU of group entries", json_schema_extra=SENSITIVE
    )
    uid_range_start: int = Field(
        default=10000, description="First UID to allocate", json_schema_extra=SENSITIVE
    )
    uid_range_end: int = Field(
        default=65000, description="Last UID to allocate", json_schema_extra=SENSITIVE
    )
    gid_range_start: int = Field(
        default=10000, description="First GID to allocate", json_schema_extra=SENSITIVE
    )
    gid_range_end: int = Field(
        default=65000, description="Last GID to allocate", json_schema_extra=SENSITIVE
    )
    default_login_shell: str = Field(
        default="/bin/bash", description="Login shell of new users", json_schema_extra=SENSITIVE
    )
    default_home_base: str = Field(
        default="/home",
        description="Base of new users' home directories",
        json_schema_extra=SENSITIVE,
    )
    user_object_classes: list[str] | None = Field(
        default=None, description="Object classes of user entries"
    )
    user_group_object_classes: list[str] | None = Field(
        default=None, description="Object classes of personal group entries"
    )
    project_group_object_classes: list[str] | None = Field(
        default=None, description="Object classes of project group entries"
    )
    personal_groups: bool | None = Field(
        default=True, description="Create a personal group per user"
    )
    waldur_username_attribute: str | None = Field(
        default=None, description="Attribute holding the Waldur username"
    )
    empty_group_member_dn: str | None = Field(
        default=None,
        description="Placeholder member of empty groups (default cn=nobody,<base_dn>)",
        json_schema_extra=SENSITIVE,
    )


class SlurmRestApiConfig(PluginBackendSettingsSchema):
    """slurmrestd connection settings (used when ``execution_mode`` is ``rest``).

    Strict: every key the REST client reads is declared.
    """

    model_config = ConfigDict(extra="forbid")

    url: str = Field(
        ...,
        description=(
            "slurmrestd endpoint: 'http(s)://host:port' or 'unix:///path/to/socket'. "
            "slurmrestd speaks plain HTTP — use https only via a TLS-terminating proxy."
        ),
        json_schema_extra=SENSITIVE,
    )
    api_version: str = Field(
        default="v0.0.43",
        description="Pinned slurmrestd data_parser API version (e.g. 'v0.0.43')",
    )
    username: str = Field(
        ...,
        description="User the agent authenticates as (sent in X-SLURM-USER-NAME)",
        json_schema_extra=SENSITIVE,
    )
    token_file: str | None = Field(
        default=None,
        description=(
            "Path to a file with the JWT token. Re-read on HTTP 401, so an "
            "external rotator (e.g. cron running 'scontrol token') keeps the "
            "agent working without restarts."
        ),
        json_schema_extra=SENSITIVE,
    )
    token_env: str | None = Field(
        default=None,
        description="Name of an environment variable holding the JWT token",
        json_schema_extra=SENSITIVE,
    )
    verify_ssl: bool = Field(
        default=True,
        description="Verify TLS certificates (for https endpoints behind a proxy)",
        json_schema_extra=SENSITIVE,
    )
    timeout: int = Field(default=30, description="HTTP request timeout in seconds")

    @model_validator(mode="after")
    def validate_token_source(self) -> SlurmRestApiConfig:
        """Require at least one token source."""
        if not self.token_file and not self.token_env:
            msg = "rest_api requires either token_file or token_env to be set"
            raise ValueError(msg)
        return self


class LmodSpiderSource(BaseModel):
    """Environment modules found by Lmod's ``spider`` on a module path."""

    model_config = ConfigDict(extra="forbid")

    type: Literal["lmod_spider"]
    modulepath: list[str] = Field(..., min_length=1, description="Module directories to scan")
    spider_command: str = Field(
        default="",
        description="Path of Lmod's spider; default is $LMOD_DIR/spider, then spider on PATH",
    )
    include_hidden: bool = Field(default=False, description="Also publish hidden modules")
    timeout_seconds: float = Field(default=600, gt=0, description="Time limit for spider")


class ContainersSource(BaseModel):
    """Container images: one package per image name, one version per tag."""

    model_config = ConfigDict(extra="forbid")

    type: Literal["containers"]
    paths: list[str] = Field(
        default_factory=list, description="Directories holding images", json_schema_extra=SENSITIVE
    )
    pattern: str = Field(default="*.sif", description="File name pattern of images")
    recursive: bool = Field(default=False, description="Also search subdirectories")
    images: list[str] = Field(
        default_factory=list,
        description="OCI image references, such as docker://ghcr.io/org/tool:1.2",
    )

    @model_validator(mode="after")
    def validate_has_images(self) -> ContainersSource:
        """A source without paths or images would fail every collection."""
        if not self.paths and not self.images:
            msg = "containers sources need paths or images"
            raise ValueError(msg)
        return self


class EessiSource(BaseModel):
    """Software of a local EESSI repository, from its EESSI-API metadata."""

    model_config = ConfigDict(extra="forbid")

    type: Literal["eessi"]
    metadata: str = Field(
        ..., description="Path or http(s) URL of the eessi_api_metadata_software.json file"
    )
    mode: Literal["owned", "availability"] = Field(
        default="availability",
        description=(
            "owned: publish the software in the cluster's catalogue; availability: mark "
            "it installed in the linked shared catalogue"
        ),
    )
    catalog_name: str = Field(
        default="EESSI", description="Name of the linked shared catalogue (availability mode)"
    )
    eessi_version: str | None = Field(
        default=None,
        description=(
            "Only versions built for this EESSI version, such as 2023.06. Required "
            "in availability mode, where it also picks the linked catalogue."
        ),
    )
    cpu_arch: str | None = Field(
        default=None,
        description="Only versions built for this CPU target, such as x86_64/amd/zen3",
    )

    @model_validator(mode="after")
    def validate_availability_version(self) -> EessiSource:
        """Availability needs the EESSI version: a module version can exist in several."""
        if self.mode == "availability" and not self.eessi_version:
            msg = "eessi sources in availability mode need eessi_version, such as 2023.06"
            raise ValueError(msg)
        return self


SoftwareSource = Annotated[
    LmodSpiderSource | ContainersSource | EessiSource, Field(discriminator="type")
]


class SlurmSoftwareCatalogSettings(SoftwareCatalogSettings):
    """``backend_settings.software_catalog`` of a SLURM offering."""

    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    sources: list[SoftwareSource] = Field(
        default_factory=list, description="Where to collect software from"
    )

    @model_validator(mode="after")
    def validate_name_is_not_shared(self) -> SlurmSoftwareCatalogSettings:
        """Keep the cluster's push off a shared catalogue its sources mark.

        The push replaces the catalogue it names with ``sync``; named like the
        shared EESSI catalogue, it would rewrite that for every offering.
        """
        for source in self.sources:
            if (
                isinstance(source, EessiSource)
                and source.mode == "availability"
                and (source.catalog_name, source.eessi_version) == (self.name, self.version)
            ):
                msg = (
                    f"software_catalog.name {self.name} {self.version} is the shared "
                    "catalogue an eessi source marks; give the cluster's catalogue its own name"
                )
                raise ValueError(msg)
        return self


class SlurmBackendSettingsSchema(HomedirSettingsSchema):
    """SLURM-specific backend settings validation.

    Based on actual SLURM plugin usage patterns from backend.py analysis.
    Home directory settings come from ``HomedirSettingsSchema``, shared with
    every other backend that declares ``supports_user_homedirs``.
    """

    model_config = ConfigDict(extra="allow")  # Allow additional settings

    # Core SLURM account management (required by backend.py)
    default_account: str = Field(..., description="Default parent account in SLURM cluster")
    default_account_policy: Literal["common", "individual", "none"] = Field(
        default="common",
        description=(
            "Controls the DefaultAccount= argument passed to 'sacctmgr add user'.\n"
            "  common     — use the configured default_account (current behaviour).\n"
            "  individual — use the resource account itself; avoids implicit\n"
            "               associations with the org-level root account.\n"
            "  none       — the agent does not manage the default: DefaultAccount= is\n"
            "               omitted and slurmdbd's own rule applies, which makes a new\n"
            "               user's first association their default and leaves an\n"
            "               existing user's default unchanged. An empty DefaultAccount\n"
            "               is not a reachable state once any association exists."
        ),
    )
    customer_prefix: str = Field(..., description="Prefix for customer account names")
    project_prefix: str = Field(..., description="Prefix for project account names")
    allocation_prefix: str = Field(..., description="Prefix for allocation account names")

    # Optional: flat hierarchy with a single parent account
    parent_account: str | None = Field(
        default=None,
        description=(
            "Parent account for new project accounts. "
            "When set, accounts are created directly under this parent "
            "instead of the customer/project hierarchy."
        ),
    )

    # Optional: scope sacctmgr/sacct commands and REST payloads to one cluster
    cluster_name: str | None = Field(
        default=None,
        description=(
            "SLURM cluster name to scope operations to. "
            "Optional in CLI mode, required when execution_mode is 'rest'."
        ),
    )

    # Execution mode: shell out to SLURM CLI tools (default) or talk to slurmrestd
    execution_mode: ExecutionMode = Field(
        default=ExecutionMode.CLI,
        description=(
            "How to talk to SLURM: 'cli' (sacctmgr/sacct binaries, default) or "
            "'rest' (slurmrestd REST API, including usage reporting; only RawUsage "
            "resets still run sacctmgr — see docs/slurm-rest-api-design.md)"
        ),
        json_schema_extra=SENSITIVE,
    )
    slurm_bin_path: NonEmptyStr | None = Field(
        default="/usr/bin",
        description=(
            "Directory the SLURM binaries (sacctmgr, sacct, scontrol, ...) are run from; "
            "in 'rest' mode, the RawUsage resets that still run sacctmgr. "
            "null runs them from $PATH"
        ),
        json_schema_extra=SENSITIVE,
    )
    command_timeout_seconds: float | None = Field(
        default=None,
        gt=0,
        description=(
            "Seconds one SLURM command (sacctmgr, sacct, ...) may run before it is "
            "killed and reported as failed (default 600). Raise it on a cluster "
            "where a month's sacct usage query takes longer"
        ),
    )
    rest_api: SlurmRestApiConfig | None = Field(
        default=None,
        description="slurmrestd connection settings, required when execution_mode is 'rest'",
    )
    usage_tres_source: UsageTresSource = Field(
        default=UsageTresSource.REQUESTED,
        description=(
            "TRES that job usage is billed on, in both execution modes: 'requested' "
            "(sacct ReqTRES, default) or 'allocated' (sacct AllocTRES, falling back "
            "to ReqTRES for jobs that never started). 'allocated' attributes "
            "untyped GPU requests to the allocated gres/gpu:<type>, but also bills "
            "CPUs the scheduler added beyond the request"
        ),
    )

    hostname: str | None = Field(
        default=None,
        description=(
            "Deprecated and ignored: the agent never reads it. Accepted so that "
            "configurations moved from an offering's plugin options validate"
        ),
    )
    root_account: str | None = Field(
        default=None,
        description=(
            "Account the top tier of the default hierarchy is created under "
            "(default: default_account, then 'root')"
        ),
    )
    enforce_offering_partitions: bool = Field(
        default=False,
        description=(
            "Thread the offering's partitions into user associations; when false "
            "they are informational only"
        ),
    )
    ldap: SlurmLdapSettings | None = Field(
        default=None,
        description=(
            "LDAP directory for project groups and their GIDs (needs the "
            "waldur-site-agent-slurm[ldap] extra)"
        ),
    )

    # Optional: default partition for user associations
    default_partition: str | None = Field(
        default=None,
        description="Partition to assign to user-account associations (e.g., 'cn', 'common')",
        json_schema_extra=SENSITIVE,
    )

    # QoS management (used by backend.py)
    qos_default: str | None = Field(
        default="normal", description="Default QoS for accounts", json_schema_extra=SENSITIVE
    )
    qos_downscaled: str | None = Field(default=None, description="QoS for downscaled accounts")
    qos_paused: str | None = Field(default=None, description="QoS for paused accounts")

    # Opt-in gate for QoS enforcement. Off by default: enforcement never
    # activates — regardless of any offering's plugin_options.enforce_qos —
    # until the operator enables it here. This keeps a remote Mastermind flag
    # from making the agent mutate SLURM QoS without the operator's consent.
    qos_enforcement_enabled: bool = Field(
        default=False,
        description=(
            "Master opt-in for QoS enforcement on this agent. False (default) "
            "disables enforcement for every offering regardless of the remote "
            "plugin_options.enforce_qos flag. Set True to allow enforcement, "
            "then scope it with enforce_offering_qos / the per-offering flag."
        ),
    )

    # Enforcement override, applied ONLY when qos_enforcement_enabled is True
    # (three-state):
    #   None  — respect the per-offering plugin_options.enforce_qos flag (default)
    #   True  — force enforcement for every offering this agent serves
    #   False — force informational mode (never touch SLURM QoS) regardless of offering
    # When enforcing, the agent grants the selected QoS on the user association
    # (QosLevel/DefaultQOS) and uses an orthogonal pause lever (GrpSubmitJobs)
    # instead of the account-QoS overwrite, so pausing never clobbers the grant.
    enforce_offering_qos: bool | None = Field(
        default=None,
        description=(
            "Override for per-offering QoS enforcement, applied only when "
            "qos_enforcement_enabled is True. None (default) respects each "
            "offering's plugin_options.enforce_qos; True forces enforcement; "
            "False forces informational mode."
        ),
    )

    # Per-account QoS management (optional, for EFP-style deployments)
    qos_management: QosManagementConfig | None = Field(
        default=None, description="Per-account QoS creation and management"
    )

    # Project directory management (optional, for sites with shared project storage)
    project_directory: ProjectDirectoryConfig | None = Field(
        default=None, description="Project directory creation and quota settings"
    )

    # Periodic limits configuration (nested object)
    periodic_limits: PeriodicLimitsConfig | None = Field(
        default=None, description="Periodic limits configuration"
    )

    software_catalog: SlurmSoftwareCatalogSettings | None = Field(
        default=None,
        description="Software to collect from the cluster and publish to Waldur in report mode",
    )

    @model_validator(mode="after")
    def validate_qos_management_flags(self) -> SlurmBackendSettingsSchema:
        """Reject incompatible qos_management flag combinations.

        ``enabled`` keeps its original meaning (create a dedicated QoS). The
        new flags are opt-in and default false, so existing qos_management
        configs are unchanged. ``apply_limits_to_qos`` needs that QoS to
        exist and must not be paired with the account-QoS-swap restore path.
        ``skip_qos_swap`` cannot coexist with qos_paused/qos_downscaled —
        those names would never be applied. With ``skip_qos_swap``,
        ``qos_default`` is also dead config (restore never applies it).
        """
        qos_mgmt = self.qos_management
        if qos_mgmt is None:
            return self
        if qos_mgmt.apply_limits_to_qos:
            if not qos_mgmt.enabled:
                msg = (
                    "qos_management.apply_limits_to_qos requires qos_management.enabled "
                    "so a dedicated per-account QoS exists to hold GrpTRESMins"
                )
                raise ValueError(msg)
            if not qos_mgmt.skip_qos_swap:
                msg = (
                    "qos_management.apply_limits_to_qos requires qos_management.skip_qos_swap "
                    "— otherwise restore/pause would overwrite the QoS that holds the budget"
                )
                raise ValueError(msg)
        if qos_mgmt.skip_qos_swap and (self.qos_paused or self.qos_downscaled):
            msg = (
                "qos_management.skip_qos_swap is set but qos_paused/qos_downscaled are "
                "also set — the account-QoS-swap pause would never run. Remove "
                "qos_paused/qos_downscaled from this offering."
            )
            raise ValueError(msg)
        if qos_mgmt.skip_qos_swap and self.qos_default and "qos_default" in self.model_fields_set:
            msg = (
                "qos_management.skip_qos_swap is set but qos_default is also set — "
                "restore_resource will not apply qos_default. Remove qos_default "
                "from this offering."
            )
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def validate_qos_enforcement_conflict(self) -> SlurmBackendSettingsSchema:
        """Reject forced QoS enforcement alongside the QoS-swap pause settings.

        Forcing enforcement is incompatible with the account-QoS-swap
        pause/downscale mechanism, which would clobber the per-association
        grant. When enforcement is forced on, the enforced path uses an
        orthogonal pause lever, so qos_paused/qos_downscaled must be dropped.
        Only fires when enforcement is actually reachable — the opt-in gate is
        on and enforcement is forced for every offering (so no offering could
        legitimately still use the swap-based pause).
        """
        forced_everywhere = self.qos_enforcement_enabled and self.enforce_offering_qos is True
        if forced_everywhere and (self.qos_paused or self.qos_downscaled):
            msg = (
                "qos_enforcement_enabled and enforce_offering_qos are both True "
                "but qos_paused/qos_downscaled are set — the account-QoS-swap "
                "pause conflicts with per-association QoS grants. Remove "
                "qos_paused/qos_downscaled (the enforced path uses an orthogonal "
                "pause lever) or unset enforce_offering_qos."
            )
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def validate_rest_mode(self) -> SlurmBackendSettingsSchema:
        """REST execution mode needs connection settings and an explicit cluster."""
        if self.execution_mode is ExecutionMode.REST:
            if self.rest_api is None:
                msg = "execution_mode is 'rest' but rest_api settings are missing"
                raise ValueError(msg)
            if not self.cluster_name:
                msg = (
                    "execution_mode is 'rest' but cluster_name is not set — REST "
                    "association payloads require an explicit cluster"
                )
                raise ValueError(msg)
        return self
