"""Backend resource requests against Waldur B: the core processor with this plugin."""

import json
from datetime import datetime, timezone
from unittest.mock import MagicMock
from uuid import UUID, uuid4

import httpx
import pytest
import respx
from waldur_api_client.client import AuthenticatedClient
from waldur_api_client.models.provider_offering_details import ProviderOfferingDetails
from waldur_api_client.models.service_provider import ServiceProvider
from waldur_site_agent.common.processors import OfferingImportableResourcesProcessor
from waldur_site_agent.common.structures import Offering

from waldur_site_agent_waldur.backend import WaldurBackend

WALDUR_A = "https://waldur-a.example.com"
WALDUR_B = "https://waldur-b.example.com"

OFFERING_A = UUID(int=0xA0)
CUSTOMER_A = UUID(int=0xA1)
PROJECT_A = UUID(int=0xA2)
REQUEST_A = UUID(int=0xA3)

OFFERING_B = UUID(int=0xB0)
CUSTOMER_B = UUID(int=0xB1)
FEDERATED_PROJECT_B = UUID(int=0xB2)
LOCAL_PROJECT_B = UUID(int=0xB3)
ERP_PROJECT_B = UUID(int=0xB4)
OTHER_CUSTOMER_PROJECT_B = UUID(int=0xB5)

COMPONENTS = {
    "node_hours": {
        "measured_unit": "Hours",
        "unit_factor": 1,
        "accounting_type": "limit",
        "label": "Node Hours",
        "target_components": {"gpu_hours": {"factor": 5.0}},
    },
}


class FakeWaldurs:
    """What Waldur A and Waldur B hold, served over mocked HTTP."""

    def __init__(self) -> None:
        self.resources_b: list[dict] = []
        self.resources_a: list[dict] = []
        self.projects_b = [
            {
                "uuid": str(FEDERATED_PROJECT_B),
                "backend_id": f"{CUSTOMER_A}_{PROJECT_A}",
                "customer_uuid": str(CUSTOMER_B),
            },
            {
                "uuid": str(LOCAL_PROJECT_B),
                "backend_id": "",
                "customer_uuid": str(CUSTOMER_B),
            },
            {
                "uuid": str(ERP_PROJECT_B),
                "backend_id": "erp_4711",
                "customer_uuid": str(CUSTOMER_B),
            },
            {
                "uuid": str(OTHER_CUSTOMER_PROJECT_B),
                "backend_id": f"{CUSTOMER_A}_{PROJECT_A}",
                "customer_uuid": str(uuid4()),
            },
        ]
        self.submitted: list[dict] = []
        self.finished = ""

    def add_resource_b(self, project: UUID | None = FEDERATED_PROJECT_B, state: str = "OK") -> str:
        resource_uuid = str(uuid4())
        entry: dict = {
            "uuid": resource_uuid,
            "name": "B resource",
            "state": state,
            "limits": {"gpu_hours": 50},
        }
        if project is not None:
            entry["project_uuid"] = str(project)
        self.resources_b.append(entry)
        return resource_uuid

    @staticmethod
    def _by_state(resources: list[dict], request: httpx.Request) -> httpx.Response:
        """Like Waldur, return every state, terminated included, unless asked for some."""
        states = request.url.params.get_list("state")
        return httpx.Response(200, json=[r for r in resources if not states or r["state"] in states])

    def mock(self, router: respx.MockRouter) -> None:
        b = f"{WALDUR_B}/api"
        router.get(f"{b}/marketplace-resources/").mock(
            side_effect=lambda request: self._by_state(self.resources_b, request)
        )
        router.get(url__regex=rf"{b}/marketplace-resources/(?P<uuid>[^/]+)/").mock(
            side_effect=lambda request, uuid: httpx.Response(
                200, json=next(r for r in self.resources_b if UUID(r["uuid"]) == UUID(uuid))
            )
        )
        router.get(f"{b}/projects/").mock(side_effect=self._projects_b)

        a = f"{WALDUR_A}/api"
        request_url = f"{a}/backend-resource-requests/{REQUEST_A}"
        now = datetime.now(tz=timezone.utc).isoformat()
        router.get(f"{request_url}/").respond(
            200,
            json={
                "url": "",
                "uuid": str(REQUEST_A),
                "created": now,
                "modified": now,
                "started": None,
                "finished": None,
                "state": "Sent",
                "offering": str(OFFERING_A),
                "offering_name": "A",
                "offering_url": "",
                "error_message": "",
                "error_traceback": "",
            },
        )
        router.post(url__regex=rf"{a}/backend-resource-requests/[^/]+/(?P<action>\w+)/").mock(
            side_effect=self._request_action
        )
        router.get(f"{a}/marketplace-provider-resources/").mock(
            side_effect=lambda request: self._by_state(self.resources_a, request)
        )
        router.get(f"{a}/projects/").mock(side_effect=self._projects_a)
        router.get(f"{a}/backend-resources/").respond(200, json=[])
        router.post(f"{a}/backend-resources/").mock(side_effect=self._submit)

    @staticmethod
    def _projects_a(request: httpx.Request) -> httpx.Response:
        found = request.url.params.get("slug") == "project-a"
        return httpx.Response(200, json=[{"uuid": str(PROJECT_A)}] if found else [])

    def _projects_b(self, request: httpx.Request) -> httpx.Response:
        customers = request.url.params.get_list("customer")
        return httpx.Response(
            200,
            json=[
                p for p in self.projects_b if not customers or p["customer_uuid"] in customers
            ],
        )

    def _request_action(self, _request: httpx.Request, action: str) -> httpx.Response:
        self.finished = action
        return httpx.Response(200, json={"status": "ok"})

    def _submit(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        self.submitted.append(body)
        now = datetime.now(tz=timezone.utc).isoformat()
        return httpx.Response(
            201,
            json={
                **body,
                "url": "",
                "uuid": str(uuid4()),
                "created": now,
                "modified": now,
                "project_name": "",
                "project_url": "",
                "offering_name": "",
                "offering_url": "",
            },
        )


@pytest.fixture()
def waldurs():
    fake = FakeWaldurs()
    with respx.mock(assert_all_called=False) as router:
        fake.mock(router)
        yield fake


@pytest.fixture()
def request_import(waldurs):
    """Run a backend resource request and return the ids offered for import."""

    def run() -> list[str]:
        settings = {
            "target_api_url": f"{WALDUR_B}/api/",
            "target_api_token": "token-b",
            "target_offering_uuid": str(OFFERING_B),
            "target_customer_uuid": str(CUSTOMER_B),
        }
        offering = Offering(
            name="A",
            waldur_api_url=f"{WALDUR_A}/api/",
            waldur_api_token="token-a",  # noqa: S106
            waldur_offering_uuid=OFFERING_A.hex,
            backend_type="waldur",
            backend_settings=settings,
            backend_components=COMPONENTS,
        )
        processor = OfferingImportableResourcesProcessor(
            offering,
            AuthenticatedClient(base_url=WALDUR_A, token="token-a"),  # noqa: S106
            resource_backend=WaldurBackend(settings, COMPONENTS),
            waldur_offering=ProviderOfferingDetails(
                uuid=OFFERING_A, customer_uuid=uuid4(), components=[], partitions=[]
            ),
            service_provider=ServiceProvider(uuid=uuid4()),
            current_user=MagicMock(),
        )
        processor.process_request(str(REQUEST_A))
        assert waldurs.finished == "set_done"
        return [body["backend_id"] for body in waldurs.submitted]

    return run


def test_resource_is_offered_in_the_waldur_a_project(waldurs, request_import):
    resource = waldurs.add_resource_b()

    assert request_import() == [resource]

    submitted = waldurs.submitted[0]
    assert UUID(submitted["project"]) == PROJECT_A
    assert UUID(submitted["offering"]) == OFFERING_A
    assert submitted["backend_metadata"] == {"limits": {"node_hours": 10}}


@pytest.mark.parametrize(
    "project",
    [LOCAL_PROJECT_B, ERP_PROJECT_B, OTHER_CUSTOMER_PROJECT_B, None],
    ids=["no backend_id", "foreign backend_id", "another organization", "missing project_uuid"],
)
def test_resource_of_an_unlinked_project_is_skipped(waldurs, request_import, project):
    waldurs.add_resource_b(project=project)
    linked = waldurs.add_resource_b()

    assert request_import() == [linked]


def test_only_live_resources_are_offered(waldurs, request_import):
    resources = {
        state: waldurs.add_resource_b(state=state)
        for state in ("Creating", "OK", "Erred", "Updating", "Terminating", "Terminated")
    }

    assert set(request_import()) == {
        resources["OK"],
        resources["Erred"],
        resources["Updating"],
    }


@pytest.mark.parametrize("state", ["Creating", "OK", "Erred", "Updating", "Terminating"])
def test_resource_known_to_waldur_a_is_not_offered(waldurs, request_import, state):
    waldurs.resources_a.append({"backend_id": waldurs.add_resource_b(), "state": state})

    assert request_import() == []
