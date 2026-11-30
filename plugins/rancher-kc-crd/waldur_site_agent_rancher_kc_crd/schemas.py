"""Backend settings schema for the rancher-kc-crd backend."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import Field, model_validator

from waldur_site_agent.common.plugin_schemas import (
    SECRET,
    SENSITIVE,
    CommonBackendSettingsSchema,
)

MIGRATION_RUNBOOK = (
    "docs/migrate-from-keycloak-mode.md in the rancher-keycloak-operator repository "
    "(https://code.opennodecloud.com/waldur/rancher-keycloak-operator)"
)

#: Settings of the removed sync mode, in which the agent wrote each member
#: into the CR. Access now comes only from the Keycloak token.
REMOVED_SYNC_SETTINGS = (
    "parent_group_name",
    "keycloak_use_user_id",
    "keycloak_user_identity_source",
    "keycloak_user_lookup",
    "keycloak_lookup_attribute",
    "keycloak_user_identity_template",
    "keycloak_user_identity_lowercase",
    "keycloak_identity_provider",
    "import_external_members",
    "identity_bridge_source",
    "external_member_username_prefix",
)


def check_removed_settings(backend_settings: dict[str, Any]) -> None:
    """Refuse a configuration written for the removed sync mode.

    ``membership_source: token`` is accepted and ignored, since token is
    the only behaviour left; ``sync`` and the sync-only settings raise
    ``ValueError`` naming the migration runbook, as silently ignoring them
    would drop every member's access on the next reconcile.
    """
    source = backend_settings.get("membership_source")
    if source not in (None, "token"):
        msg = (
            f"membership_source: {source!r} is no longer supported: rancher-kc-crd "
            "only writes role bindings, and Rancher access comes from the Keycloak "
            f"token. Migrate as described in {MIGRATION_RUNBOOK}, then drop "
            "membership_source from the config"
        )
        raise ValueError(msg)
    removed = sorted(k for k in REMOVED_SYNC_SETTINGS if k in backend_settings)
    if removed:
        msg = (
            f"rancher-kc-crd no longer supports {', '.join(removed)} (sync mode was "
            f"removed; access comes from the Keycloak token). See {MIGRATION_RUNBOOK}"
        )
        raise ValueError(msg)


class RancherKcCrdBackendSettingsSchema(CommonBackendSettingsSchema):
    """Settings for the ``rancher-kc-crd`` backend."""

    membership_source: Literal["token"] | None = Field(
        default=None,
        description=(
            "Deprecated, accepted for older configs: 'token' is the only behaviour. "
            "Rancher access comes from a Keycloak protocol mapper that writes the "
            "group names into the token; the agent writes one binding per role_map / "
            "cluster_role_map entry with no members"
        ),
    )
    namespace: str | None = Field(
        default=None,
        description="Namespace the custom resources are written to (default 'waldur-system')",
        json_schema_extra=SENSITIVE,
    )
    kubeconfig_path: str | None = Field(
        default=None, description="Kubeconfig file; in-cluster config when unset",
        json_schema_extra=SENSITIVE,
    )
    context: str | None = Field(
        default=None, description="Kubeconfig context", json_schema_extra=SENSITIVE
    )
    role_map: dict[str, str] | None = Field(
        default=None, description="Waldur project role to Rancher project role",
        json_schema_extra=SENSITIVE,
    )
    cluster_role_map: dict[str, str] | None = Field(
        default=None,
        description="Waldur role to Rancher cluster role; no cluster bindings when unset",
        json_schema_extra=SENSITIVE,
    )
    group_name_template: str | None = Field(
        default=None,
        description="Project group template (default 'c_${cluster_id}_${rp_uuid}_${role_name}')",
        json_schema_extra=SENSITIVE,
    )
    cluster_group_name_template: str | None = Field(
        default=None,
        description=(
            "Cluster group template "
            "(default 'c_${cluster_id}_${resource_uuid}_cluster_${role_name}')"
        ),
        json_schema_extra=SENSITIVE,
    )
    waldur_api_url: str | None = Field(
        default=None,
        description=(
            "Waldur API the backend reads resource projects from; "
            "pull_resource does nothing without it"
        ),
        json_schema_extra=SENSITIVE,
    )
    waldur_api_token: str | None = Field(
        default=None, description="Token for waldur_api_url", json_schema_extra=SECRET
    )
    waldur_verify_ssl: bool | None = Field(
        default=None,
        description="Verify TLS for waldur_api_url (default true)",
        json_schema_extra=SENSITIVE,
    )

    @model_validator(mode="before")
    @classmethod
    def reject_sync_mode(cls, data: Any) -> Any:  # noqa: ANN401
        """Point a sync-mode config at the migration runbook."""
        if isinstance(data, dict):
            check_removed_settings(data)
        return data
