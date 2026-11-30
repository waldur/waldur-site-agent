"""The rancher-kc-crd settings schema is applied when the agent loads its configuration."""

from __future__ import annotations

import copy
import logging
from typing import Any

import pytest

from waldur_site_agent.common.structures import RootConfiguration
from waldur_site_agent_rancher_kc_crd.schemas import RancherKcCrdBackendSettingsSchema

BACKENDS = ['rancher-kc-crd']

VALID_SETTINGS: dict[str, Any] = {
    "namespace": "waldur-system",
    "role_map": {
        "PROJECT.MANAGER": "project-owner"
    },
    "cluster_role_map": {
        "PROJECT.ADMIN": "cluster-member"
    },
    "waldur_api_url": "https://waldur.example.com/api/",
    "waldur_api_token": "t"
}


def _load(settings: dict[str, Any], backend: str):
    offering = {
        "name": "Schema test",
        "waldur_api_url": "https://waldur.example.com/api/",
        "waldur_api_token": "token",
        "waldur_offering_uuid": "0" * 32,
        "backend_type": backend,
        "order_processing_backend": backend,
        "backend_settings": settings,
    }
    return RootConfiguration(offerings=[offering]).to_agent_configuration().waldur_offerings[0]


def _schema_warnings(caplog) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.levelno == logging.WARNING and "Plugin schema validation failed" in r.getMessage()
    ]


@pytest.mark.parametrize("backend", BACKENDS)
def test_valid_settings_load_without_warnings(backend, caplog):
    with caplog.at_level(logging.WARNING):
        loaded = _load(copy.deepcopy(VALID_SETTINGS), backend)
    assert _schema_warnings(caplog) == []
    assert set(VALID_SETTINGS) <= set(loaded.backend_settings)


@pytest.mark.parametrize("backend", BACKENDS)
def test_misspelt_key_is_reported(backend, caplog):
    settings = copy.deepcopy(VALID_SETTINGS)
    settings['role_mapping'] = {'PROJECT.MANAGER': 'project-owner'}
    with caplog.at_level(logging.WARNING):
        loaded = _load(settings, backend)
    assert any('role_mapping' in m for m in _schema_warnings(caplog))
    # A schema problem is a warning: the settings are still loaded as written.
    assert loaded.backend_settings['role_mapping'] == {'PROJECT.MANAGER': 'project-owner'}


# ---------------------------------------------------------------------
# Removed sync mode
# ---------------------------------------------------------------------


def test_membership_source_token_is_accepted(caplog):
    settings = copy.deepcopy(VALID_SETTINGS)
    settings["membership_source"] = "token"
    with caplog.at_level(logging.WARNING):
        _load(settings, "rancher-kc-crd")
    assert _schema_warnings(caplog) == []


@pytest.mark.parametrize(
    ("extra", "error"),
    [
        ({"membership_source": "sync"}, "migrate-from-keycloak-mode.md"),
        ({"keycloak_user_identity_source": "civil_number"}, "keycloak_user_identity_source"),
        ({"keycloak_use_user_id": True}, "keycloak_use_user_id"),
        ({"parent_group_name": "c_${cluster_id}"}, "parent_group_name"),
        ({"import_external_members": True}, "import_external_members"),
    ],
)
def test_sync_mode_settings_are_rejected(extra, error, caplog):
    with pytest.raises(ValueError, match=error):
        RancherKcCrdBackendSettingsSchema(**extra)
    settings = {**copy.deepcopy(VALID_SETTINGS), **extra}
    with caplog.at_level(logging.WARNING):
        _load(settings, "rancher-kc-crd")
    assert any(error in m for m in _schema_warnings(caplog))
