"""LiteLLM plugin-specific Pydantic schemas for configuration validation."""

from __future__ import annotations

import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from waldur_site_agent.common.plugin_schemas import (
    SECRET,
    SENSITIVE,
    CommonBackendSettingsSchema,
    PluginComponentSchema,
)


class LiteLLMComponentSchema(PluginComponentSchema):
    """LiteLLM management component validation."""

    model_config = ConfigDict(extra="allow")


class OpenWebUISettingsSchema(BaseModel):
    """Open WebUI (chat surface) settings, nested under the LiteLLM backend settings.

    Optional as a whole: an offering that sells API keys only omits the block and the
    agent never talks to Open WebUI.
    """

    model_config = ConfigDict(extra="allow")

    api_url: str = Field(
        ..., description="Open WebUI base URL for the admin API, e.g. https://chat.example.com",
        json_schema_extra=SENSITIVE,
    )
    api_token: str = Field(
        ..., description="Admin API token used to manage accounts", json_schema_extra=SECRET
    )
    url: str | None = Field(
        default=None,
        description=(
            "User-facing chat URL surfaced on the resource in the portal; "
            "defaults to not advertising a chat surface at all"
        ),
        json_schema_extra=SENSITIVE,
    )
    account_provisioning: str | None = Field(
        default="sso",
        description=(
            "'sso' (default): accounts appear on first login through the identity "
            "provider and the agent only ever revokes; any account under a member's "
            "address is taken as theirs. 'managed_password': the agent creates the "
            "account with a per-person password derived from 'password_secret'. "
            "Both require ENABLE_SIGNUP=False on Open WebUI"
        ),
        json_schema_extra=SENSITIVE,
    )
    password_secret: str | None = Field(
        default=None,
        description=(
            "Secret each created account's password is derived from (HMAC over the "
            "address; print one with waldur-litellm-chat-password). Required when "
            "account_provisioning is 'managed_password'. Use a new random value: "
            "never the old initial_password, which members were told"
        ),
        json_schema_extra=SECRET,
    )
    initial_password: str | None = Field(
        default=None,
        description=(
            "No longer used. It was the password given to every created account; "
            "see password_secret"
        ),
        json_schema_extra=SECRET,
    )
    # A date as well as a string: YAML reads an unquoted ``2026-11-14`` as a date.
    bind_accounts_created_before: datetime.datetime | datetime.date | str | None = Field(
        default=None,
        description=(
            "ISO date or datetime (UTC). A member's existing Open WebUI account created "
            "before it is adopted as the agent's own -- the upgrade path for accounts "
            "made before the agent recorded which ones it created. Unset: only accounts "
            "the agent creates, or that an identity provider created, are adopted. "
            "Only read under managed_password: under sso every account is adopted"
        ),
        json_schema_extra=SENSITIVE,
    )
    delete_accounts_on_removal: bool | None = Field(
        default=False,
        description=(
            "Delete the Open WebUI account when access is revoked instead of demoting "
            "it to 'pending'. Demotion is the default: it ends access just as "
            "completely and keeps the person's chat history"
        ),
        json_schema_extra=SENSITIVE,
    )
    verify_ssl: bool | None = Field(
        default=None, description="Verify Open WebUI's TLS certificate (default true)",
        json_schema_extra=SENSITIVE,
    )
    timeout: float | None = Field(
        default=None, description="Per-request timeout in seconds (default 30)"
    )


class LiteLLMBackendSettingsSchema(CommonBackendSettingsSchema):
    """LiteLLM management backend settings validation."""

    model_config = ConfigDict(extra="allow")

    api_url: str = Field(
        ..., description="LiteLLM proxy base URL, e.g. https://litellm.example.com",
        json_schema_extra=SENSITIVE,
    )
    api_token: str = Field(
        ..., description="LiteLLM master or admin key used for the management API",
        json_schema_extra=SECRET
    )
    models: list | None = Field(
        default=None,
        description="Model allowlist pushed onto every key; omit to allow every model",
        json_schema_extra=SENSITIVE,
    )
    budget_duration: str | None = Field(
        default=None,
        description=(
            "Ignored: the max_budget backstop always resets on the 1st of the month "
            "('1mo'), the month Waldur counts limits in. Any other value is logged"
        ),
    )
    tpm_limit: int | None = Field(
        default=None, description="Default tokens-per-minute cap applied to each key"
    )
    rpm_limit: int | None = Field(
        default=None, description="Default requests-per-minute cap applied to each key"
    )
    verify_ssl: bool | None = Field(
        default=None,
        description="Verify the proxy's TLS certificate (default true)",
        json_schema_extra=SENSITIVE,
    )
    timeout: float | None = Field(
        default=None, description="Per-request timeout in seconds (default 30)"
    )
    resource_backend_id_source: Literal["slug", "uuid"] = Field(
        default="uuid",
        description=(
            "What a new resource's backend id, and so its key aliases "
            "'<backend_id>-<n>', derive from. 'uuid' (default): the resource UUID hex, "
            "which no hand-made key shares. 'slug': allocation_prefix plus the "
            "user-chosen resource slug; a create whose slot pattern already holds keys "
            "the plugin did not mint for it is refused. Existing resources keep the "
            "backend id they were provisioned with"
        ),
    )
    ownership_retention_months: int | None = Field(
        default=None,
        ge=1,
        description=(
            "Calendar months, counting the current one, that a removed member's LiteLLM "
            "user record is kept so the chat usage they had keeps billing to the "
            "resource. Default 12; keep it at least the agent's reporting_periods, and "
            "the same on every agent sharing the proxy"
        ),
    )
    openwebui: OpenWebUISettingsSchema | None = Field(
        default=None,
        description=(
            "Chat surface. Omit for an API-only offering. When set, membership sync "
            "also provisions and revokes Open WebUI accounts, and chat usage is billed "
            "back to the resource that owns the person's address"
        ),
    )


class LiteLLMUsageComponentSchema(PluginComponentSchema):
    """LiteLLM usage reporting component validation (token and cost meters)."""

    model_config = ConfigDict(extra="allow")


class LiteLLMUsageBackendSettingsSchema(CommonBackendSettingsSchema):
    """LiteLLM usage reporting backend settings validation."""

    model_config = ConfigDict(extra="allow")

    api_url: str = Field(..., description="LiteLLM proxy base URL", json_schema_extra=SENSITIVE)
    component_metrics: dict | None = Field(
        default=None,
        description=(
            "Extra Waldur component -> usage metric pairs, for components not named "
            "after the metric they read. Components called input_tokens, "
            "output_tokens, uncached_input_tokens, cache_read_tokens, "
            "cache_write_tokens or token_cost are metered without being listed here. "
            "The metric must be one of those six; token_cost is LiteLLM's own "
            "per-model USD spend, and uncached_input_tokens plus the two cache metrics "
            "split input_tokens. Two components may read the same "
            "metric, which is how an offering caps cost on a LIMIT component and "
            "bills it on a USAGE one: {inference_cost: token_cost}"
        ),
    )
    usage_cache_ttl: float | None = Field(
        default=None,
        description=(
            "Seconds a fetched month of usage rows stays reusable across the resources "
            "of one reporting pass; 0 disables the reuse. Defaults to half the agent's "
            "report period (WALDUR_SITE_AGENT_REPORT_PERIOD_MINUTES, 30 by default), "
            "so one pass is covered and the next refetches"
        ),
    )
    api_token: str = Field(
        ..., description="LiteLLM master or admin key used for the spend API",
        json_schema_extra=SECRET
    )
    verify_ssl: bool | None = Field(
        default=None,
        description="Verify the proxy's TLS certificate (default true)",
        json_schema_extra=SENSITIVE,
    )
    timeout: float | None = Field(
        default=None, description="Per-request timeout in seconds (default 30)"
    )
