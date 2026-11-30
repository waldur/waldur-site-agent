"""The backend writes every mapped role with no members and reads no one's roles.

Access comes from a Keycloak protocol mapper that asks Waldur at token
time, so the agent must not read anyone's roles or report per-user state,
and a configuration written for the removed sync mode is refused.
"""

import uuid
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from waldur_site_agent_rancher_kc_crd import backend as backend_module
from waldur_site_agent_rancher_kc_crd.backend import RancherKcCrdBackend

ROLE_MAP = {"project_admin": "waldur-project-admin", "project_member": "project-member"}
CLUSTER_ROLE_MAP = {"cluster_admin": "waldur-cluster-admin"}
SETTINGS = {
    "namespace": "waldur-system",
    "role_map": ROLE_MAP,
    "cluster_role_map": CLUSTER_ROLE_MAP,
    "waldur_api_url": "https://waldur.example.com/api/",
    "waldur_api_token": "t",
}


def _backend(**overrides) -> RancherKcCrdBackend:
    with patch("waldur_site_agent_rancher_kc_crd.backend.CrdClient"):
        return RancherKcCrdBackend({**SETTINGS, **overrides}, {})


def _resource() -> SimpleNamespace:
    return SimpleNamespace(
        uuid=uuid.uuid4(), slug="rs", backend_id="c-m-abc", customer_slug="", project_slug=""
    )


def _rp(state: str = "Creating") -> SimpleNamespace:
    return SimpleNamespace(uuid=uuid.uuid4(), name="alpha", state=state, limits={"cpu": 4})


def _pull(backend: RancherKcCrdBackend, rps: list, cr_status: dict | None = None):
    resource = _resource()
    backend.crd.get.return_value = {"status": cr_status or {"phase": "Ready"}}
    backend.crd.list_for_resource.return_value = []
    with (
        patch.object(backend, "_fetch_resource_projects", return_value=rps),
        patch.object(backend, "_call_set_rp_state_ok") as set_ok,
    ):
        info = backend.pull_resource(resource)
    return resource, info, set_ok


def test_cr_has_every_mapped_role_without_members() -> None:
    backend = _backend()
    rp = _rp()
    resource, _info, _ok = _pull(backend, [rp])

    spec = backend.crd.apply.call_args[0][0]["spec"]
    assert spec["keycloak"] == {
        "roleBindings": [
            {
                "groupName": f"c_c-m-abc_{rp.uuid.hex}_project_admin",
                "rancherRole": "waldur-project-admin",
            },
            {
                "groupName": f"c_c-m-abc_{rp.uuid.hex}_project_member",
                "rancherRole": "project-member",
            },
        ]
    }
    assert spec["cluster"] == {
        "keycloak": {
            "roleBindings": [
                {
                    "groupName": f"c_c-m-abc_{resource.uuid.hex}_cluster_cluster_admin",
                    "rancherRole": "waldur-cluster-admin",
                }
            ]
        }
    }
    assert spec["resourceProjectUuid"] == rp.uuid.hex
    assert spec["resourceQuotas"]


def test_custom_group_templates_are_rendered() -> None:
    backend = _backend(
        group_name_template="p_${cluster_id}_${rp_uuid_short}_${role_name}",
        cluster_group_name_template="k_${cluster_id}_${role_name}",
    )
    rp = _rp()
    _pull(backend, [rp])
    spec = backend.crd.apply.call_args[0][0]["spec"]
    names = [b["groupName"] for b in spec["keycloak"]["roleBindings"]]
    assert names == [
        f"p_c-m-abc_{rp.uuid.hex[:8]}_project_admin",
        f"p_c-m-abc_{rp.uuid.hex[:8]}_project_member",
    ]
    assert spec["cluster"]["keycloak"]["roleBindings"][0]["groupName"] == "k_c-m-abc_cluster_admin"


def test_no_user_lists_are_read_and_no_users_reported() -> None:
    # The list_users endpoints are not even imported any more.
    assert not hasattr(backend_module, "marketplace_provider_resource_projects_list_users_list")
    assert not hasattr(backend_module, "marketplace_provider_resources_list_users_list")
    backend = _backend()
    resource, info, _ok = _pull(backend, [_rp(), _rp()])
    assert info.users == []
    assert backend.crd.apply.call_count == 2
    assert backend.get_membership_sync_report(resource) is None


def test_rp_state_follows_cr_status() -> None:
    backend = _backend()
    rp = _rp("Creating")
    *_rest, set_ok = _pull(backend, [rp], {"phase": "Ready"})
    set_ok.assert_called_once_with(rp)


def test_orphan_crs_are_pruned() -> None:
    backend = _backend()
    backend.crd.get.return_value = {"status": {}}
    backend.crd.list_for_resource.return_value = [{"metadata": {"name": "rs-deadbeef"}}]
    with patch.object(backend, "_fetch_resource_projects", return_value=[]):
        backend.pull_resource(_resource())
    backend.crd.delete.assert_called_once_with("rs-deadbeef")


def test_without_waldur_client_pull_is_a_noop() -> None:
    backend = _backend(waldur_api_url=None, waldur_api_token=None)
    assert backend.pull_resource(_resource()) is None
    backend.crd.apply.assert_not_called()


def test_add_and_remove_user_are_noops() -> None:
    backend = _backend()
    with patch.object(backend, "pull_resource") as pull:
        assert backend.add_user(_resource(), "alice", role_name="project_admin") is True
        assert backend.remove_user(_resource(), "alice", role_name="project_admin") is True
    pull.assert_not_called()
    backend.crd.apply.assert_not_called()


def test_membership_source_token_is_still_accepted() -> None:
    _backend(membership_source="token")


def test_sync_mode_refuses_to_start_and_names_the_runbook() -> None:
    with pytest.raises(ValueError, match="migrate-from-keycloak-mode.md"):
        _backend(membership_source="sync")


@pytest.mark.parametrize(
    "key",
    ["keycloak_user_identity_source", "parent_group_name", "import_external_members"],
)
def test_sync_only_settings_refuse_to_start(key: str) -> None:
    with pytest.raises(ValueError, match=key):
        _backend(**{key: "x"})
