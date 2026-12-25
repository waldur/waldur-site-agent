from unittest import mock, TestCase
from tests.fixtures import user_me_api_response
from waldur_site_agent.common import structures
from waldur_site_agent.backend import structures as backend_structures
from waldur_site_agent.common.processors import OfferingImportableResourcesProcessor
from waldur_site_agent.backend import backends
from waldur_api_client.client import AuthenticatedClient
from waldur_api_client.models.backend_resource_req import BackendResourceReq
from waldur_api_client.models.resource import Resource
from waldur_api_client.models.project import Project
from waldur_api_client.models.backend_resource import BackendResource
from waldur_api_client.models.backend_resource_req_state_enum import (
    BackendResourceReqStateEnum,
)
from waldur_api_client.models.provider_offering_details import ProviderOfferingDetails
from waldur_api_client.models.service_provider import ServiceProvider
import datetime
import json

import uuid

import respx
import httpx


class BackendResourceRequestTest(TestCase):
    BASE_URL = "https://waldur.example.com"

    def setUp(self):
        respx.start()
        self.project_prefix = "w-"
        self.project_slug = "test-project"
        self.project_uuid = uuid.uuid4()
        self.offering = structures.Offering(
            name="test-offering",
            waldur_offering_uuid=str(uuid.uuid4()),
            backend_type="slurm",
            backend_settings={"project_prefix": self.project_prefix},
            waldur_api_url=f"{self.BASE_URL}/api/",
            waldur_api_token="test_token",
        )
        self.waldur_rest_client = AuthenticatedClient(
            base_url=self.BASE_URL,
            token="test_token",
        )
        self.project_account = f"{self.project_prefix}{self.project_slug}"
        self.request_uuid = str(uuid.uuid4())
        self.backend_resource_request = BackendResourceReq(
            url="",
            uuid=self.request_uuid,
            created=datetime.datetime.now(),
            modified=datetime.datetime.now(),
            started=None,
            finished=None,
            state=BackendResourceReqStateEnum.SENT,
            offering=self.offering.uuid,
            offering_name=self.offering.name,
            offering_url="",
            error_message="",
            error_traceback="",
        )

    def tearDown(self) -> None:
        respx.stop()

    def mock_waldur_client(self):
        respx.get(f"{self.BASE_URL}/api/users/me/").respond(
            200,
            json=user_me_api_response(base_url=self.BASE_URL),
        )
        customer_uuid = uuid.uuid4()
        offering_details = ProviderOfferingDetails(
            uuid=uuid.UUID(self.offering.uuid),
            customer_uuid=customer_uuid,
            components=[],
        )
        respx.get(
            f"{self.BASE_URL}/api/marketplace-provider-offerings/{self.offering.uuid}/"
        ).respond(200, json=offering_details.to_dict())
        service_provider = ServiceProvider(
            uuid=uuid.uuid4(),
            customer_uuid=customer_uuid,
        )
        respx.get(f"{self.BASE_URL}/api/marketplace-service-providers/").respond(
            200, json=[service_provider.to_dict()]
        )
        resources = [Resource(backend_id="test-backend-id-00").to_dict()]
        respx.get(f"{self.BASE_URL}/api/backend-resource-requests/{self.request_uuid}/").respond(
            200, json=self.backend_resource_request.to_dict()
        )
        status_response = {"status": "ok"}
        respx.post(
            f"{self.BASE_URL}/api/backend-resource-requests/{self.request_uuid}/start_processing/"
        ).respond(200, json=status_response)
        respx.post(
            f"{self.BASE_URL}/api/backend-resource-requests/{self.request_uuid}/set_done/"
        ).respond(200, json=status_response)
        respx.get(f"{self.BASE_URL}/api/marketplace-provider-resources/").respond(
            200, json=resources
        )
        projects = [Project(slug=self.project_slug, uuid=uuid.uuid4()).to_dict()]
        respx.get(f"{self.BASE_URL}/api/projects/").respond(200, json=projects)
        backend_resources = [
            httpx.Response(
                200,
                json=[
                    BackendResource(
                        url="",
                        uuid=str(uuid.uuid4()),
                        backend_id="test-backend-id-00",
                        name="existing-backend-resource",
                        created=datetime.datetime.now(),
                        modified=datetime.datetime.now(),
                        project=str(uuid.uuid4()),
                        project_name="test-project",
                        project_url="",
                        offering=self.offering.uuid,
                        offering_name=self.offering.name,
                        offering_url="",
                    ).to_dict()
                ],
            ),
            httpx.Response(200, json=[]),
            httpx.Response(200, json=[]),
        ]
        respx.get(f"{self.BASE_URL}/api/backend-resources/").mock(side_effect=backend_resources)
        respx.post(f"{self.BASE_URL}/api/backend-resources/").respond(
            201,
            json=BackendResource(
                url="",
                uuid=str(uuid.uuid4()),
                backend_id="test-backend-id-01",
                name="existing-backend-resource",
                created=datetime.datetime.now(),
                modified=datetime.datetime.now(),
                project=str(uuid.uuid4()),
                project_name="test-project",
                project_url="",
                offering=self.offering.uuid,
                offering_name=self.offering.name,
                offering_url="",
            ).to_dict(),
        )

    @mock.patch("waldur_site_agent.common.processors.utils.get_backend_for_offering")
    def test_process_backend_resource_requests_creates_request(
        self,
        mock_get_backend,
    ):
        local_resources = [
            backend_structures.BackendResourceInfo(
                backend_id="test-resource-id-00",
                parent_id=self.project_account,
            ),
            backend_structures.BackendResourceInfo(
                backend_id="test-resource-id-01",
                parent_id=self.project_account,
            ),
            backend_structures.BackendResourceInfo(
                backend_id="test-resource-id-02",
                parent_id=self.project_slug,
            ),
        ]

        mock_backend = backends.UnknownBackend()
        mock_backend.backend_type = "test"
        mock_backend.list_resources = mock.Mock(return_value=local_resources)
        mock_backend.get_resource_limits = mock.Mock(return_value={})
        mock_get_backend.return_value = (mock_backend, "1.0.0")

        self.mock_waldur_client()

        processor = OfferingImportableResourcesProcessor(self.offering, self.waldur_rest_client)
        processor.process_request(self.request_uuid)

        mock_backend.list_resources.assert_called_once()
        mock_backend.get_resource_limits.assert_called_once()

    def _offer(
        self,
        local_resource: backend_structures.BackendResourceInfo,
        backend_settings: dict,
        projects_override: list[dict] | None = None,
    ) -> list[dict]:
        """Run a request over one backend resource and return what was sent to Waldur."""
        respx.reset()  # A subtest must not see the calls of the previous one.
        self.offering.backend_settings = backend_settings
        self.mock_waldur_client()
        projects = [
            Project(slug="another-project", uuid=uuid.uuid4()).to_dict(),
            Project(slug=self.project_slug, uuid=self.project_uuid).to_dict(),
        ]

        def list_projects(request: httpx.Request) -> httpx.Response:
            if projects_override is not None:
                return httpx.Response(200, json=projects_override)
            # Like Waldur (django_filters.CharFilter -> CharField(strip=True)),
            # which strips whitespace and ignores an empty slug.
            slug = (request.url.params.get("slug") or "").strip()
            return httpx.Response(200, json=[p for p in projects if not slug or p["slug"] == slug])

        self.projects_route = respx.get(f"{self.BASE_URL}/api/projects/").mock(
            side_effect=list_projects
        )
        respx.get(f"{self.BASE_URL}/api/backend-resources/").mock(
            side_effect=None, return_value=httpx.Response(200, json=[])
        )
        create_route = respx.post(f"{self.BASE_URL}/api/backend-resources/")

        backend = backends.UnknownBackend()
        backend.backend_type = "test"
        backend.list_resources = mock.Mock(return_value=[local_resource])
        backend.get_resource_limits = mock.Mock(return_value={})
        with mock.patch(
            "waldur_site_agent.common.processors.utils.get_backend_for_offering",
            return_value=(backend, "1.0.0"),
        ):
            processor = OfferingImportableResourcesProcessor(
                self.offering, self.waldur_rest_client
            )
            processor.process_request(self.request_uuid)

        # Skipping a resource does not fail the request.
        set_done_url = (
            f"{self.BASE_URL}/api/backend-resource-requests/{self.request_uuid}/set_done/"
        )
        self.assertTrue(respx.post(set_done_url).called)
        return [json.loads(call.request.content) for call in create_route.calls]

    def test_resource_is_offered_in_its_parent_project(self):
        cases = [
            ({"project_prefix": self.project_prefix}, self.project_account),
            ({}, self.project_slug),
            ({"project_prefix": None}, self.project_slug),
            ({"project_prefix": ""}, self.project_slug),
        ]
        for backend_settings, parent_id in cases:
            with self.subTest(backend_settings=backend_settings, parent_id=parent_id):
                resource = backend_structures.BackendResourceInfo(
                    backend_id="test-resource-id", parent_id=parent_id
                )
                offered = self._offer(resource, backend_settings=backend_settings)

                self.assertEqual(
                    [("test-resource-id", self.project_uuid)],
                    [(item["backend_id"], uuid.UUID(item["project"])) for item in offered],
                )

    def test_resource_without_parent_project_is_not_offered(self):
        settings_cases = [
            {},
            {"project_prefix": None},
            {"project_prefix": ""},
            {"project_prefix": self.project_prefix},
        ]
        for parent_id in ("", "   ", None):
            resource = backend_structures.BackendResourceInfo(
                backend_id="test-resource-id",
                parent_id=parent_id,  # ty: ignore[invalid-argument-type]
            )
            for backend_settings in settings_cases:
                with self.subTest(parent_id=parent_id, backend_settings=backend_settings):
                    self.assertEqual([], self._offer(resource, backend_settings=backend_settings))
                    self.assertFalse(self.projects_route.called)

    def test_resource_whose_parent_is_only_the_prefix_or_whitespace_is_not_offered(self):
        for parent_id in (self.project_prefix, f"{self.project_prefix}   "):
            with self.subTest(parent_id=parent_id):
                resource = backend_structures.BackendResourceInfo(
                    backend_id="test-resource-id", parent_id=parent_id
                )
                self.assertEqual(
                    [],
                    self._offer(resource, backend_settings={"project_prefix": self.project_prefix}),
                )
                self.assertFalse(self.projects_route.called)

    def test_resource_is_not_offered_when_project_lookup_is_ambiguous_or_mismatched(self):
        resource = backend_structures.BackendResourceInfo(
            backend_id="test-resource-id", parent_id=self.project_account
        )
        mismatched = [Project(slug="another-project", uuid=uuid.uuid4()).to_dict()]
        ambiguous = [
            Project(slug=self.project_slug, uuid=self.project_uuid).to_dict(),
            Project(slug="another-project", uuid=uuid.uuid4()).to_dict(),
        ]
        for name, response_projects in (("mismatched", mismatched), ("ambiguous", ambiguous)):
            with self.subTest(case=name):
                offered = self._offer(
                    resource,
                    backend_settings={"project_prefix": self.project_prefix},
                    projects_override=response_projects,
                )
                self.assertEqual([], offered)
                self.assertTrue(self.projects_route.called)
