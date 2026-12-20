"""Regression tests for #148.

A create order interrupted after SLURM has the account and before Waldur has its
backend ID is processed again. It must finish the account it created, recognised
by the marker in the account's description, and never take anybody else's.

Drives the order processor and ``SlurmBackend`` against the slurm-emulator, through
its ``sacctmgr`` and its slurmrestd; only the calls to Waldur are replaced.
"""

from __future__ import annotations

import shutil
import uuid
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import httpx
import pytest
from waldur_site_agent_slurm.backend import SlurmBackend

from waldur_site_agent.backend.exceptions import (
    BackendError,
    BackendNotReadyError,
    DuplicateResourceError,
)
from waldur_site_agent.backend.structures import ClientResource
from waldur_site_agent.common import processors
from waldur_site_agent.common.processors import OfferingOrderProcessor

_SACCTMGR = shutil.which("sacctmgr")

needs_emulator = pytest.mark.skipif(
    _SACCTMGR is None, reason="slurm-emulator sacctmgr not on PATH"
)

_COMPONENTS = {
    "cpu": {
        "measured_unit": "minutes",
        "unit_factor": 60,
        "accounting_type": "limit",
        "label": "CPU",
    }
}
POLICIES = {"project_slug": "proj", "resource_slug": "alloc-1"}


class Killed(BaseException):
    """The agent's process dies: no handler of the order path may run."""


def _backend(**extra) -> SlurmBackend:
    settings = {
        "default_account": "root",
        "customer_prefix": "c-",
        "project_prefix": "p-",
        "allocation_prefix": "",
        "enable_user_homedir_account_creation": False,
        **extra,
    }
    return SlurmBackend(settings, _COMPONENTS)


@pytest.fixture(params=["cli", "rest"])
def emulated(request, tmp_path, monkeypatch):
    """Backends on one emulated cluster, over the CLI or slurmrestd."""
    monkeypatch.setenv("SLURM_EMULATOR_STATE_FILE", str(tmp_path / "emu_state.json"))
    monkeypatch.setenv("SLURM_EMULATOR_TIME_FILE", str(tmp_path / "emu_time.json"))
    monkeypatch.setenv("SLURM_JWT", "token")
    settings = {"slurm_bin_path": str(Path(_SACCTMGR).parent)}
    if request.param == "cli":
        return lambda **extra: _backend(**settings, **extra)

    from emulator.api.slurmrestd.app import create_app  # noqa: PLC0415
    from emulator.slurm_version import current  # noqa: PLC0415
    from starlette.testclient import TestClient  # noqa: PLC0415

    rest_api = {
        "url": "http://testserver",
        "api_version": current().api_version,
        "username": "root",
        "token_env": "SLURM_JWT",
    }

    def backend(**extra) -> SlurmBackend:
        result = _backend(
            execution_mode="rest", cluster_name="default", rest_api=rest_api, **settings, **extra
        )
        result.client._http = TestClient(create_app())
        return result

    return backend


def _resource(policy: str = "project_slug", name: str = "My Allocation") -> MagicMock:
    resource = MagicMock()
    resource.uuid = uuid.uuid4()
    resource.name = name
    resource.slug = "alloc-1"
    resource.backend_id = ""
    resource.customer_slug, resource.customer_name = "cust", "Cust"
    resource.project_slug, resource.project_name = "proj", "Proj"
    resource.limits.to_dict.return_value = {"cpu": 10}
    resource.offering_plugin_options.additional_properties = {
        "account_name_generation_policy": policy
    }
    return resource


def _create(backend: SlurmBackend, resource: MagicMock, set_backend_id=None) -> str:
    """One attempt of the order path to create the resource."""
    processor = OfferingOrderProcessor.__new__(OfferingOrderProcessor)
    processor.offering = SimpleNamespace(
        name="offering", uuid="offering-uuid", backend_settings=backend.backend_settings
    )
    processor.resource_backend = backend
    processor.waldur_rest_client = None
    processor._resolve_plan_limits = lambda *_: {}
    processor._fetch_service_provider_ssh_keys = dict
    with (
        patch.object(
            processors.marketplace_provider_resources_set_backend_id,
            "sync",
            side_effect=set_backend_id,
        ),
        patch.object(processors.marketplace_provider_resources_set_limits, "sync"),
    ):
        return processor._create_resource(resource, {}).backend_id


def _allocations(backend: SlurmBackend) -> set[str]:
    return {
        account.name
        for account in backend.client.list_resources()
        if account.name != "root" and not account.name.startswith(("c-", "p-"))
    }


@needs_emulator
@pytest.mark.parametrize(("policy", "account"), POLICIES.items())
class TestRetriedOrder:
    def test_waldur_did_not_record_the_backend_id(self, emulated, policy, account):
        backend, resource = emulated(), _resource(policy)
        with pytest.raises(httpx.ConnectError):
            _create(backend, resource, set_backend_id=httpx.ConnectError("API down"))

        assert _create(backend, resource) == account
        assert _allocations(backend) == {account}
        assert backend.client.get_resource_limits(account) == {"cpu": 600}

    def test_agent_died_before_setting_limits(self, emulated, policy, account):
        backend, resource = emulated(), _resource(policy)
        with (
            patch.object(backend.client, "set_resource_limits", side_effect=Killed),
            pytest.raises(Killed),
        ):
            _create(backend, resource)
        assert not backend.client.get_resource_limits(account)

        assert _create(emulated(), resource) == account
        assert _allocations(backend) == {account}
        assert backend.client.get_resource_limits(account) == {"cpu": 600}


@needs_emulator
def test_resource_name_with_a_field_separator(emulated):
    """``|`` separates the fields of the record the description is read back from."""
    backend, resource = emulated(), _resource(name="GPU | training")
    with pytest.raises(httpx.ConnectError):
        _create(backend, resource, set_backend_id=httpx.ConnectError("API down"))
    assert _create(backend, resource) == "proj"
    assert _allocations(backend) == {"proj"}


def test_qos_is_created_with_its_limits_in_one_command():
    """An agent stopped midway cannot leave a QoS without its limits."""
    backend = _backend()
    with patch.object(backend.client, "_execute_command") as execute:
        backend.client.create_qos(
            "proj",
            flags="DenyOnLimit",
            grp_tres="cpu=10",
            max_jobs=1,
            max_submit=0,
            max_wall="60",
            min_tres_per_job="cpu=1",
        )
        backend.client.create_qos("bare")
    assert [call.args[0] for call in execute.call_args_list] == [
        ["add", "qos", "proj", "set", "flags=DenyOnLimit", "GrpTRES=cpu=10", "MaxJobs=1"]
        + ["MaxSubmit=0", "MaxWall=60", "MinTRESPerJob=cpu=1"],
        ["add", "qos", "bare"],
    ]


@needs_emulator
class TestAccountQos:
    @pytest.mark.parametrize("skip_qos_swap", [False, True])
    def test_agent_died_between_creating_and_attaching_the_qos(self, emulated, skip_qos_swap):
        settings = {"qos_management": {"enabled": True, "skip_qos_swap": skip_qos_swap}}
        backend, resource = emulated(**settings), _resource()
        with (
            patch.object(backend, "_attach_account_qos", side_effect=Killed),
            pytest.raises(Killed),
        ):
            _create(backend, resource)
        assert backend.client.qos_exists("proj")
        assert backend.client.get_current_account_default_qos("proj") != "proj"

        assert _create(emulated(**settings), resource) == "proj"
        assert "proj" in backend.client.get_current_account_qos("proj").split(",")
        assert backend.client.get_current_account_default_qos("proj") == "proj"


@needs_emulator
class TestForeignAccount:
    def test_another_resources_account_is_not_adopted(self, emulated):
        backend = emulated()
        assert _create(backend, _resource()) == "proj"
        assert _create(backend, _resource()) == "proj-0"
        assert _allocations(backend) == {"proj", "proj-0"}

    def test_unmarked_account_is_not_adopted(self, emulated):
        backend = emulated()
        backend.client.create_resource("p-proj", "Proj", "p-proj")
        backend.client.create_resource("proj", "My Allocation", "p-proj", "p-proj")
        assert _create(backend, _resource()) == "proj-0"

    @pytest.mark.parametrize("after", ["", "|", "|p-proj|"])
    def test_marker_written_into_a_resource_name_is_ignored(self, emulated, after):
        """A user names their resource after the marker of somebody else's."""
        backend, victim = emulated(), _resource()
        _create(backend, _resource(name=f"x {backend._account_marker(victim)}{after}"))
        assert _create(backend, victim) == "proj-0"

    def test_project_account_is_not_adopted(self, emulated):
        """Equal prefixes: the project's own account has the first candidate name."""
        backend, resource = emulated(project_prefix=""), _resource()
        resource.project_name = f"x {backend._account_marker(resource)}"
        assert _create(backend, resource) == "proj-0"

    def test_another_projects_account_is_not_adopted(self, emulated):
        backend, resource = emulated(), _resource("resource_slug")
        name = f"x {backend._account_marker(resource)}|p-proj"
        backend.client.create_resource("alloc-1", name, "alloc-1")
        with pytest.raises(BackendError, match="already exist"):
            _create(backend, resource)

    def test_live_account_is_not_set_up_again(self, emulated):
        """A forced sync that briefly saw no account must not redo its creation."""
        backend, resource = emulated(), _resource()
        resource.backend_id = _create(backend, resource)
        backend.client.set_resource_limits("proj", {"cpu": 5})
        with (
            patch.object(backend, "_on_backend_resource_created") as set_up,
            pytest.raises(DuplicateResourceError),
        ):
            backend.create_resource_with_id(resource, "proj")
        set_up.assert_not_called()
        assert backend.client.get_resource_limits("proj") == {"cpu": 5}


class TestOwnership:
    """The check itself, for what both clients can answer."""

    def _with_account(self, account: ClientResource | None) -> SlurmBackend:
        backend = _backend()
        backend.client = MagicMock()
        backend.client.get_resource.return_value = account
        return backend

    def test_slurm_lower_cases_descriptions(self):
        resource = _resource(name="Mixed CASE")
        description = _backend()._get_backend_resource_description(resource)
        backend = self._with_account(ClientResource("proj", description.lower(), "p-proj"))
        assert backend._is_created_for("proj", resource)

    def test_unreadable_account_fails_the_attempt(self):
        """"Not ours" would make a second account, and BackendError err the order."""
        backend = self._with_account(None)
        backend._create_backend_resource = MagicMock(return_value=False)
        with pytest.raises(BackendNotReadyError):
            backend.create_resource_with_id(_resource(), "proj")
        backend.client.get_resource.side_effect = BackendError("slurmdbd is down")
        with pytest.raises(BackendNotReadyError):
            backend.create_resource_with_id(_resource(), "proj")
