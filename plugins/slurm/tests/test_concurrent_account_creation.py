"""Two offerings of one cluster creating one project's allocations at the same time.

In event mode each offering's orders run on a thread of their own, and under
``account_name_generation_policy: project_slug`` every offering's first candidate
name for a project's allocation is the same. Each order must still get an account
of its own, whether the clash is seen by the agent or reported by SLURM.
"""

from __future__ import annotations

import datetime
import threading
import time
from types import SimpleNamespace
from typing import Any
from unittest import mock
from unittest.mock import MagicMock

import httpx
import pytest
from waldur_api_client.types import UNSET
from waldur_site_agent_slurm.backend import SlurmBackend
from waldur_site_agent_slurm.client import SlurmClient
from waldur_site_agent_slurm.rest_client import SlurmRestClient

from waldur_site_agent.backend import backends
from waldur_site_agent.backend.exceptions import BackendError, DuplicateResourceError
from waldur_site_agent.backend.structures import ClientResource
from waldur_site_agent.common.processors import OfferingBaseProcessor

_COMPONENTS = {
    "cpu": {
        "measured_unit": "minutes",
        "unit_factor": 1,
        "accounting_type": "limit",
        "label": "CPU",
    }
}


class Cluster:
    """Accounts of one cluster, created the way slurmrestd does: add or update.

    ``get_resource`` waits after reading, so two creations that are not serialised
    both find a name free. An account keeps its description and organization,
    which the agent reads to tell whose an account it did not create is.
    """

    def __init__(self) -> None:
        self.accounts: dict[str, ClientResource] = {}
        self.lock = threading.Lock()

    def client(self) -> MagicMock:
        client = MagicMock()

        def get_resource(name: str) -> ClientResource | None:
            with self.lock:
                account = self.accounts.get(name)
            time.sleep(0.05)
            return account

        def create_resource(
            name: str,
            description: str,
            organization: str,
            parent_name: str | None = None,  # noqa: ARG001
        ) -> str:
            with self.lock:
                self.accounts[name] = ClientResource(
                    name=name, description=description, organization=organization
                )
            return name

        client.get_resource.side_effect = get_resource
        client.create_resource.side_effect = create_resource
        client.get_association.return_value = None
        return client


def _backend(client: MagicMock) -> SlurmBackend:
    backend = SlurmBackend(
        {"default_account": "root", "customer_prefix": "c-", "project_prefix": "p-",
         "allocation_prefix": "a-"},
        _COMPONENTS,
    )
    backend.client = client
    backend._setup_resource_limits = MagicMock(return_value={})  # type: ignore[method-assign]
    backend.post_create_resource = MagicMock()  # type: ignore[method-assign]
    return backend


def _resource(name: str) -> MagicMock:
    resource = MagicMock()
    resource.uuid = f"uuid-{name}"
    resource.name = name
    resource.slug = name
    resource.backend_id = ""
    resource.customer_slug = "cust"
    resource.project_slug = "proj"
    resource.customer_name = "Cust"
    resource.project_name = "Proj"
    resource.limits = None
    resource.created = datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc)
    resource.end_date = UNSET
    resource.offering_plugin_options.additional_properties = {
        "account_name_generation_policy": "project_slug"
    }
    return resource


def _create(backend: SlurmBackend, resource: MagicMock) -> str:
    """Create through the processor's retry, as an order of one offering does."""
    processor = SimpleNamespace(
        resource_backend=backend,
        offering=SimpleNamespace(backend_settings={}),
        _check_backend_id_uniqueness=lambda _backend_id: True,
        _backend_id_uniqueness_enabled=lambda: False,
    )
    info = OfferingBaseProcessor._create_resource_with_uniqueness_check(
        processor,  # type: ignore[arg-type]
        resource,
        {},
    )
    return info.backend_id


def _create_concurrently(backends_and_resources: list[tuple[SlurmBackend, MagicMock]]) -> list:
    start = threading.Barrier(len(backends_and_resources))
    results: list[Any] = [None] * len(backends_and_resources)

    def run(index: int, backend: SlurmBackend, resource: MagicMock) -> None:
        start.wait()
        try:
            results[index] = _create(backend, resource)
        except Exception as e:  # noqa: BLE001
            results[index] = e

    threads = [
        threading.Thread(target=run, args=(i, backend, resource))
        for i, (backend, resource) in enumerate(backends_and_resources)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    return results


class TestOneAgent:
    def test_concurrent_orders_of_one_project_get_accounts_of_their_own(self):
        cluster = Cluster()
        orders = [(_backend(cluster.client()), _resource(f"alloc-{i}")) for i in range(3)]

        backend_ids = _create_concurrently(orders)

        assert all(isinstance(backend_id, str) for backend_id in backend_ids), backend_ids
        assert len(set(backend_ids)) == 3
        # Each account was created once, for its own order: it carries that
        # order's name and marker, not another's.
        for (backend, resource), backend_id in zip(orders, backend_ids, strict=True):
            assert cluster.accounts[backend_id].description == (
                backend._get_backend_resource_description(resource)
            )

    def test_without_the_lock_the_orders_share_an_account(self, monkeypatch):
        """The control: the cluster double does reproduce the race."""
        monkeypatch.setattr(backends, "_create_lock", lambda _name: threading.Lock())
        cluster = Cluster()
        orders = [(_backend(cluster.client()), _resource(f"alloc-{i}")) for i in range(2)]

        backend_ids = _create_concurrently(orders)

        assert backend_ids[0] == backend_ids[1]


class TestAnotherCreator:
    """An account created by someone else between the check and the create."""

    def test_the_order_moves_on_to_the_next_name(self):
        """The account SLURM reports is another resource's.

        Its marker is not this order's, so the order does not take it over.
        """
        client = MagicMock()
        client.get_association.return_value = None
        others: dict[str, ClientResource] = {}

        def get_resource(name: str) -> ClientResource | None:
            return others.get(name)

        def create_resource(name: str, **_: Any) -> str:  # noqa: ANN401
            if name == "a-proj":
                # Created by someone else after the agent found the name free.
                others[name] = ClientResource(
                    name=name,
                    description="other waldur-resource-uuid0123456789abcdef",
                    organization="p-proj",
                )
                raise DuplicateResourceError(name)
            return name

        client.get_resource.side_effect = get_resource
        client.create_resource.side_effect = create_resource

        assert _create(_backend(client), _resource("alloc")) == "a-proj-0"

    def test_a_parent_account_created_meanwhile_does_not_fail_the_order(self):
        client = MagicMock()
        client.get_resource.return_value = None
        client.get_association.return_value = None

        def create_resource(name: str, **_: Any) -> str:  # noqa: ANN401
            if name in {"c-cust", "p-proj"}:
                raise DuplicateResourceError(name)
            return name

        client.create_resource.side_effect = create_resource

        assert _create(_backend(client), _resource("alloc")) == "a-proj"


class TestSlurmReportsAnExistingAccount:
    def test_sacctmgr_already_existing_account_is_a_duplicate(self):
        client = SlurmClient(slurm_tres={})
        output = " Already existing account a-proj on cluster cluster1"
        with mock.patch.object(client, "execute_command", side_effect=BackendError(output)):
            with pytest.raises(DuplicateResourceError):
                client.create_resource("a-proj", "alloc", "p-proj", "p-proj")

    def test_another_sacctmgr_failure_stays_a_failure(self):
        client = SlurmClient(slurm_tres={})
        output = " error: Problem adding account"
        with mock.patch.object(client, "execute_command", side_effect=BackendError(output)):
            with pytest.raises(BackendError) as excinfo:
                client.create_resource("a-proj", "alloc", "p-proj", "p-proj")
        assert not isinstance(excinfo.value, DuplicateResourceError)

    @staticmethod
    def _rest_client(status: int, monkeypatch: pytest.MonkeyPatch) -> SlurmRestClient:
        monkeypatch.setenv("SLURM_JWT", "test-token")

        def handler(request: httpx.Request) -> httpx.Response:
            if request.method == "POST" and request.url.path.endswith("/accounts_association/"):
                return httpx.Response(status)
            return httpx.Response(200, json={"meta": {}, "errors": [], "warnings": []})

        return SlurmRestClient(
            slurm_tres={},
            rest_settings={
                "url": "http://localhost:6820",
                "api_version": "v0.0.43",
                "username": "waldur-agent",
                "token_env": "SLURM_JWT",
            },
            cluster_name="testcluster",
            transport=httpx.MockTransport(handler),
        )

    def test_slurmrestd_not_modified_is_a_duplicate(self, monkeypatch):
        client = self._rest_client(304, monkeypatch)
        with pytest.raises(DuplicateResourceError):
            client.create_resource("a-proj", "alloc", "p-proj", "p-proj")

    def test_slurmrestd_created_is_not(self, monkeypatch):
        client = self._rest_client(200, monkeypatch)
        assert client.create_resource("a-proj", "alloc", "p-proj", "p-proj") == "a-proj"
