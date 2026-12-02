"""Backend settings schema for the nextcloud backend."""

from __future__ import annotations

from typing import Literal

from pydantic import Field, NonNegativeInt, model_validator
from waldur_site_agent.common.plugin_schemas import SECRET, SENSITIVE, CommonBackendSettingsSchema


class NextcloudBackendSettingsSchema(CommonBackendSettingsSchema):
    """Settings for the ``nextcloud`` backend."""

    nextcloud_url: str = Field(..., description="Nextcloud base URL", json_schema_extra=SENSITIVE)
    admin_username: str = Field(..., description="Admin account used for the OCS API")
    admin_password: str = Field(
        ..., description="Admin password or app password", json_schema_extra=SECRET
    )
    group_prefix: str | None = Field(
        default=None, description="Prefix of the group per resource (default 'waldur-')",
        json_schema_extra=SENSITIVE,
    )
    default_storage_quota_gb: int | None = Field(
        default=None, ge=0, description="Quota when an order has no storage limit (default 25)"
    )
    allow_resharing: bool | None = Field(
        default=None, description="Allow members to re-share the group folder (default false)",
        json_schema_extra=SENSITIVE,
    )
    preprovision_users: bool | None = Field(
        default=None,
        description=(
            "Create accounts via user_oidc before the first login "
            "(default false; personal resources always do)"
        ),
        json_schema_extra=SENSITIVE,
    )
    oidc_provider_id: int | None = Field(
        default=None, ge=1,
        description=(
            "user_oidc provider id (occ user_oidc:provider); "
            "needed for preprovision_users and personal resources"
        ),
        json_schema_extra=SENSITIVE,
    )
    resource_mode: Literal["group_folder", "personal"] | None = Field(
        default=None,
        description=(
            "What a resource provisions: a shared Group Folder ('group_folder', default) "
            "or the members' personal quota ('personal')"
        ),
        json_schema_extra=SENSITIVE,
    )
    plan_resource_modes: dict[str, Literal["group_folder", "personal"]] | None = Field(
        default=None,
        description="Resource mode per plan, keyed by plan UUID or plan name",
        json_schema_extra=SENSITIVE,
    )
    personal_base_quota_gb: int | None = Field(
        default=None,
        ge=0,
        description=(
            "Quota every user has without personal storage, in GiB (set it to Nextcloud's "
            "default quota); personal storage comes on top (default 0)"
        ),
    )
    personal_quota_on_removal: Literal["default", "none"] | NonNegativeInt | None = Field(
        default=None,
        description=(
            "Personal quota a user goes back to when leaving a personal resource: bytes, "
            "'default' (Nextcloud's default quota, the default) or 'none'"
        ),
    )

    @model_validator(mode="after")
    def require_provider_for_account_creation(self) -> NextcloudBackendSettingsSchema:
        """Accounts are created under one user_oidc provider; name it.

        Pre-provisioning creates them, and so do personal resources, because a
        personal quota needs an account.
        """
        personal = "personal" in [self.resource_mode, *(self.plan_resource_modes or {}).values()]
        if (self.preprovision_users or personal) and self.oidc_provider_id is None:
            raise ValueError(
                "preprovision_users and personal resources require oidc_provider_id "
                "(the numeric id from 'occ user_oidc:provider')"
            )
        return self
