import json
import unittest
import uuid
from datetime import datetime, timezone
from unittest import mock

import httpx
import respx
from waldur_api_client import AuthenticatedClient, models
from waldur_api_client.models import ResourceState, ServiceProvider
from waldur_api_client.models.merged_plugin_options import MergedPluginOptions
from waldur_api_client.models.offering_state import OfferingState
from waldur_api_client.models.offering_user_state import OfferingUserState
from waldur_api_client.models.order_details_attributes import OrderDetailsAttributes
from waldur_api_client.models.order_details_limits import OrderDetailsLimits
from waldur_api_client.models.order_state import OrderState
from waldur_api_client.models.request_types import RequestTypes
from waldur_api_client.models.resource_limits import ResourceLimits
from waldur_api_client.models.resource_offering_plugin_options import (
    ResourceOfferingPluginOptions,
)
from waldur_api_client.models.username_generation_policy_enum import UsernameGenerationPolicyEnum

from tests.fixtures import OFFERING, user_me_api_response
from waldur_site_agent.backend.structures import ClientResource
from waldur_site_agent.common import MARKETPLACE_SITE_AGENT_OFFERING_TYPE
from waldur_site_agent.common.processors import OfferingOrderProcessor


def account_description(waldur_resource: dict) -> str:
    """Description of the resource's SLURM account: its name and ownership marker."""
    resource_uuid = uuid.UUID(str(waldur_resource["uuid"])).hex
    return f"{waldur_resource['name']} waldur-resource-{resource_uuid}"


def setup_common_respx_mocks(
    base_url: str,
    waldur_user: dict,
    waldur_offering: dict,
    waldur_resource: dict,
    waldur_resource_team: list | None = None,
    waldur_offering_users: dict | None = None,
    resource_backend_id: str | None = None,
) -> None:
    """Setup common respx mocks for order processing tests."""
    respx.get(f"{base_url}/api/users/me/").respond(200, json=waldur_user)
    respx.get(f"{base_url}/api/marketplace-provider-offerings/{OFFERING.uuid}/").respond(
        200, json=waldur_offering
    )
    if resource_backend_id:
        waldur_resource_with_backend_id = waldur_resource.copy()
        waldur_resource_with_backend_id["backend_id"] = resource_backend_id
        respx.get(f"{base_url}/api/marketplace-provider-resources/{waldur_resource['uuid']}/").mock(
            side_effect=[
                httpx.Response(200, json=waldur_resource),
                httpx.Response(200, json=waldur_resource_with_backend_id),
            ]
        )
    else:
        respx.get(
            f"{base_url}/api/marketplace-provider-resources/{waldur_resource['uuid']}/"
        ).respond(200, json=waldur_resource)

    if waldur_resource_team is not None:
        respx.get(
            f"{base_url}/api/marketplace-provider-resources/{waldur_resource['uuid']}/team/"
        ).respond(200, json=waldur_resource_team)

    if waldur_offering_users is not None:
        respx.get(
            f"{base_url}/api/marketplace-offering-users/", params={"offering_uuid": OFFERING.uuid}
        ).respond(200, json=[waldur_offering_users])

    respx.post(
        f"{base_url}/api/marketplace-provider-resources/{waldur_resource['uuid']}/set_backend_id/"
    ).respond(200, json={"status": "OK"})
    respx.post(
        f"{base_url}/api/marketplace-provider-resources/{waldur_resource['uuid']}/set_limits/"
    ).respond(200, json={"status": "OK"})
    if waldur_offering_users is not None:
        respx.get(
            f"{base_url}/api/marketplace-provider-offerings/{waldur_offering_users['offering_uuid']}/"
        ).respond(200, json=waldur_offering)
    service_provider = ServiceProvider(uuid=uuid.uuid4())
    respx.get(
        f"{base_url}/api/marketplace-service-providers/",
        params={"customer_uuid": waldur_offering["customer_uuid"]},
    ).respond(200, json=[service_provider.to_dict()])
    # Mock offering-scoped service and course account endpoints (empty by default)
    respx.get(
        url__regex=rf".*/api/marketplace-provider-offerings/{OFFERING.uuid}/list_project_service_accounts/.*",
    ).respond(200, json=[])
    respx.get(
        url__regex=rf".*/api/marketplace-provider-offerings/{OFFERING.uuid}/list_course_accounts/.*",
    ).respond(200, json=[])


def setup_order_respx_mocks(base_url: str, order_uuid: str, waldur_order: dict):
    """Setup respx mocks for order-specific endpoints."""
    order_copy = waldur_order.copy()
    respx.get(
        f"{base_url}/api/marketplace-orders/",
        params={"offering_uuid": OFFERING.uuid, "state": ["pending-provider", "executing"]},
    ).respond(200, json=[order_copy])
    respx.get(f"{base_url}/api/marketplace-orders/{order_uuid}/").respond(200, json=order_copy)
    respx.post(f"{base_url}/api/marketplace-orders/{order_uuid}/approve_by_provider/").respond(
        200, json={"detail": "Order approved."}
    )
    respx.post(f"{base_url}/api/marketplace-orders/{order_uuid}/set_state_done/").respond(
        200, json={}
    )
    respx.post(
        f"{base_url}/api/marketplace-orders/{uuid.UUID(order_uuid)}/set_state_erred/"
    ).respond(200, json={})
    respx.get(f"{base_url}/api/marketplace-orders/{uuid.UUID(order_uuid)}/").respond(
        200, json=order_copy
    )
    respx.post(
        f"{base_url}/api/marketplace-orders/{uuid.UUID(order_uuid)}/approve_by_provider/"
    ).respond(200, json={})
    respx.post(
        f"{base_url}/api/marketplace-orders/{uuid.UUID(order_uuid)}/set_state_done/"
    ).respond(200, json={})
    return respx.post(
        f"{base_url}/api/marketplace-orders/{uuid.UUID(order_uuid)}/set_state_erred/"
    ).respond(200, json={})


def setup_slurm_client_mocks(slurm_client_class: mock.Mock, get_resource_side_effect=None):
    """Setup common SLURM client mocks."""
    slurm_client = slurm_client_class.return_value
    slurm_client.get_association.return_value = None
    slurm_client._execute_command.return_value = ""

    if get_resource_side_effect:
        slurm_client.get_resource.side_effect = get_resource_side_effect
    else:
        slurm_client.get_resource.return_value = None

    return slurm_client


@mock.patch(
    "waldur_site_agent_slurm.backend.SlurmClient",
    autospec=True,
)
class CreationOrderTest(unittest.TestCase):
    BASE_URL = "https://waldur.example.com"

    def setUp(self) -> None:
        respx.start()
        self.allocation_uuid = uuid.uuid4().hex
        self.project_uuid = uuid.uuid4().hex
        self.customer_uuid = uuid.uuid4().hex
        self.order_uuid = uuid.UUID("2c76f6ea-3482-4cb9-a975-ae0235ba4ac7").hex
        self.resource_uuid = uuid.uuid4().hex
        self.waldur_order = models.OrderDetails(
            uuid=self.order_uuid,
            type_=RequestTypes.CREATE,
            resource_name="test-allocation-01",
            project_slug="project-1",
            customer_slug="customer-1",
        ).to_dict()
        self.waldur_user = user_me_api_response(base_url=self.BASE_URL, username="test-user")

        self.waldur_offering = models.Offering(
            uuid=OFFERING.uuid,
            name=OFFERING.name,
            created=datetime(2024, 1, 1, tzinfo=timezone.utc),
            state=OfferingState.ACTIVE,
            type_=MARKETPLACE_SITE_AGENT_OFFERING_TYPE,
            plugin_options=MergedPluginOptions(
                username_generation_policy=UsernameGenerationPolicyEnum.SERVICE_PROVIDER,
            ),
            customer_uuid=uuid.uuid4().hex,
        ).to_dict()

        self.waldur_resource = models.Resource(
            uuid=self.resource_uuid,
            name="sample-resource-1",
            offering_type=MARKETPLACE_SITE_AGENT_OFFERING_TYPE,
            project_slug="project-1",
            customer_slug="customer-1",
            customer_name="test-allocation-01",
            resource_type="Slurm",
            resource_uuid=self.allocation_uuid,
            project_uuid=self.project_uuid,
            slug="sample-resource-1",
            state=ResourceState.CREATING,
            offering_plugin_options=ResourceOfferingPluginOptions.from_dict(
                {
                    "account_name_generation_policy": "resource_name",
                    "account_name_prefix": "hpc_",
                }
            ),
            limits=ResourceLimits.from_dict(
                {
                    "cpu": 10,
                    "mem": 20,
                }
            ),
        ).to_dict()
        self.team_member = models.ProjectUser(
            uuid=uuid.uuid4(),
            username="test-offering-user-01",
            url="https://waldur.example.com/api/users/test-offering-user-01/",
            full_name="Test Offering User 01",
            role="admin",
            expiration_time=datetime(2024, 1, 1, tzinfo=timezone.utc),
            offering_user_username="test-offering-user-01",
            offering_user_state=OfferingUserState.OK,
        ).to_dict()
        self.waldur_resource_team = [self.team_member]
        self.waldur_offering_user = models.OfferingUser(
            username="test-offering-user-01",
            user_uuid=self.team_member["uuid"],
            offering_uuid=OFFERING.uuid,
            created=datetime(2024, 1, 1, tzinfo=timezone.utc),
            modified=datetime(2024, 1, 1, tzinfo=timezone.utc),
            state=OfferingUserState.OK,
        ).to_dict()
        self.client_patcher = mock.patch("waldur_site_agent.common.utils.get_client")
        self.mock_get_client = self.client_patcher.start()

        self.mock_client = AuthenticatedClient(
            base_url=self.BASE_URL,
            token=OFFERING.api_token,
            headers={},
        )

    def tearDown(self) -> None:
        respx.stop()
        self.client_patcher.stop()

    def test_allocation_creation(self, slurm_client_class: mock.Mock) -> None:
        allocation_account = "hpc_sample-resource-1"
        project_account = "hpc_project-1"
        self.waldur_order.update(
            {
                "uuid": self.order_uuid,
                "state": "pending-provider",
                "type": "Create",
                "resource_name": "test-allocation-01",
                "project_slug": "project-1",
                "customer_slug": "customer-1",
                "marketplace_resource_uuid": str(self.resource_uuid),
            }
        )
        # Setup common mocks
        setup_common_respx_mocks(
            self.BASE_URL,
            self.waldur_user,
            self.waldur_offering,
            self.waldur_resource,
            self.waldur_resource_team,
            self.waldur_offering_user,
            allocation_account,
        )
        request_order_set_as_error = setup_order_respx_mocks(
            self.BASE_URL, self.order_uuid, self.waldur_order
        )
        slurm_client = setup_slurm_client_mocks(slurm_client_class)

        processor = OfferingOrderProcessor(OFFERING, self.mock_client)
        processor.process_offering()

        assert request_order_set_as_error.call_count == 0
        assert slurm_client.create_resource.call_count == 3

        slurm_client.create_resource.assert_called_with(
            name=allocation_account,
            description=account_description(self.waldur_resource),
            organization=project_account,
            parent_name=project_account,
        )
        slurm_client.create_association.assert_called_with(
            self.waldur_offering_user["username"], allocation_account, "root"
        )

    def test_allocation_creation_with_project_slug(self, slurm_client_class: mock.Mock) -> None:
        self.waldur_order.update(
            {
                "uuid": self.order_uuid,
                "state": "pending-provider",
                "type": "Create",
                "resource_name": "test-allocation-01",
                "project_slug": "project-1",
                "customer_slug": "customer-1",
                "marketplace_resource_uuid": str(self.resource_uuid),
            }
        )
        self.waldur_resource["offering_plugin_options"] = {
            "account_name_generation_policy": "project_slug"
        }
        offering_user_username = "test-offering-user-01"

        project_account = "hpc_project-1"
        allocation_account = project_account  # With project_slug policy, use project-based name

        # Setup common mocks
        setup_common_respx_mocks(
            self.BASE_URL,
            self.waldur_user,
            self.waldur_offering,
            self.waldur_resource,
            self.waldur_resource_team,
            self.waldur_offering_user,
            allocation_account,
        )
        setup_order_respx_mocks(self.BASE_URL, self.order_uuid, self.waldur_order)
        slurm_client = setup_slurm_client_mocks(slurm_client_class)

        processor = OfferingOrderProcessor(OFFERING, self.mock_client)
        processor.process_offering()

        assert slurm_client.create_resource.call_count == 3

        slurm_client.create_resource.assert_called_with(
            name=allocation_account,
            description=account_description(self.waldur_resource),
            organization=project_account,
            parent_name=project_account,
        )
        slurm_client.create_association.assert_called_with(
            offering_user_username, allocation_account, "root"
        )

    def test_allocation_creation_with_empty_customer_slug(
        self, slurm_client_class: mock.Mock
    ) -> None:
        """Test allocation creation failure with empty customer_slug."""
        self.waldur_order.update(
            {
                "uuid": self.order_uuid,
                "state": "pending-provider",
                "type": "Create",
                "resource_name": "test-allocation-01",
                "customer_slug": "customer-1",
                "project_slug": "project-1",
                "marketplace_resource_uuid": str(self.resource_uuid),
            }
        )

        self.waldur_resource["customer_slug"] = None

        setup_common_respx_mocks(
            self.BASE_URL,
            self.waldur_user,
            self.waldur_offering,
            self.waldur_resource,
            self.waldur_resource_team,
            self.waldur_offering_user,
        )
        request_order_set_as_error = setup_order_respx_mocks(
            self.BASE_URL, self.order_uuid, self.waldur_order
        )
        slurm_client = setup_slurm_client_mocks(slurm_client_class)

        processor = OfferingOrderProcessor(OFFERING, self.mock_client)

        processor.process_offering()

        assert request_order_set_as_error.call_count == 1
        error_request = request_order_set_as_error.calls[0].request
        assert "unset or missing slug fields" in error_request.content.decode()

    def test_allocation_creation_with_empty_project_slug(
        self, slurm_client_class: mock.Mock
    ) -> None:
        """Test allocation creation failure with empty project_slug."""
        self.waldur_order.update(
            {
                "uuid": self.order_uuid,
                "state": "pending-provider",
                "type": "Create",
                "resource_name": "test-allocation-01",
                "customer_slug": "customer-1",
                "project_slug": "project-1",
                "marketplace_resource_uuid": str(self.resource_uuid),
            }
        )

        self.waldur_resource["project_slug"] = ""

        setup_common_respx_mocks(
            self.BASE_URL,
            self.waldur_user,
            self.waldur_offering,
            self.waldur_resource,
            self.waldur_resource_team,
            self.waldur_offering_user,
        )
        request_order_set_as_error = setup_order_respx_mocks(
            self.BASE_URL, self.order_uuid, self.waldur_order
        )
        slurm_client = setup_slurm_client_mocks(slurm_client_class)

        processor = OfferingOrderProcessor(OFFERING, self.mock_client)

        # Process offering - should catch BackendError and mark order as erred
        processor.process_offering()

        # Check that the order was marked as erred due to empty project_slug
        assert request_order_set_as_error.call_count == 1
        error_request = request_order_set_as_error.calls[0].request
        assert "unset or missing slug fields" in error_request.content.decode()


@mock.patch(
    "waldur_site_agent_slurm.backend.SlurmClient",
    autospec=True,
)
class TerminationOrderTest(unittest.TestCase):
    base_url = "https://waldur.example.com"

    def setUp(self) -> None:
        respx.start()
        self.marketplace_resource_uuid = str(uuid.uuid4())
        self.resource_uuid = uuid.uuid4().hex
        self.project_uuid = uuid.uuid4().hex
        self.order_uuid = uuid.uuid4().hex

        # Create order data
        self.waldur_order = models.OrderDetails(
            uuid=self.order_uuid,
            type_=RequestTypes.TERMINATE,
            resource_name="test-allocation-01",
            project_uuid=uuid.UUID(self.project_uuid),
            customer_uuid=uuid.uuid4(),
            offering_uuid=OFFERING.uuid,
            marketplace_resource_uuid=self.marketplace_resource_uuid,
            project_name="Test project",
            customer_name="Test customer",
            resource_uuid=self.resource_uuid,
            state=OrderState.EXECUTING,
            offering_type=MARKETPLACE_SITE_AGENT_OFFERING_TYPE,
            project_slug="project-1",
            customer_slug="customer-1",
            created=datetime(2024, 1, 1, tzinfo=timezone.utc),
        ).to_dict()

        # Create resource data
        self.waldur_resource = models.Resource(
            uuid=self.marketplace_resource_uuid,
            name="test-allocation-01",
            backend_id=f"hpc_{self.resource_uuid[:5]}_test-allocation-01"[:34],
            resource_uuid=uuid.UUID(self.resource_uuid),
            project_uuid=uuid.UUID(self.project_uuid),
            offering_type=MARKETPLACE_SITE_AGENT_OFFERING_TYPE,
            state=ResourceState.OK,
            created=datetime(2024, 1, 1, tzinfo=timezone.utc),
        ).to_dict()

        # Create user data
        self.waldur_user = user_me_api_response(base_url=self.base_url, username="test-user")

        # Create offering data
        self.waldur_offering = models.Offering(
            uuid=OFFERING.uuid,
            name=OFFERING.name,
            created=datetime(2024, 1, 1, tzinfo=timezone.utc),
            state=OfferingState.ACTIVE,
            type_=MARKETPLACE_SITE_AGENT_OFFERING_TYPE,
            plugin_options=MergedPluginOptions(
                username_generation_policy=UsernameGenerationPolicyEnum.SERVICE_PROVIDER,
            ),
            customer_uuid=uuid.uuid4().hex,
        ).to_dict()

        self.client_patcher = mock.patch("waldur_site_agent.common.utils.get_client")
        self.mock_get_client = self.client_patcher.start()

        self.mock_client = AuthenticatedClient(
            base_url=self.base_url,
            token=OFFERING.api_token,
            timeout=600,
            headers={},
        )

    def tearDown(self) -> None:
        respx.stop()
        self.client_patcher.stop()

    def test_allocation_deletion(self, slurm_client_class: mock.Mock) -> None:
        setup_common_respx_mocks(
            self.base_url,
            self.waldur_user,
            self.waldur_offering,
            self.waldur_resource,
        )
        respx.post(
            f"{self.base_url}/api/marketplace-orders/{self.order_uuid}/set_state_done/"
        ).respond(200, json={})
        erred_response = respx.post(
            f"{self.base_url}/api/marketplace-orders/{self.order_uuid}/set_state_erred/"
        ).respond(200, json={})

        # Setup order-specific mocks
        respx.get(
            f"{self.base_url}/api/marketplace-orders/",
            params={"offering_uuid": OFFERING.uuid, "state": ["pending-provider", "executing"]},
        ).respond(200, json=[self.waldur_order])
        respx.get(f"{self.base_url}/api/marketplace-orders/{self.order_uuid}/").respond(
            200, json=self.waldur_order
        )

        slurm_client = slurm_client_class.return_value
        slurm_client.get_resource.return_value = ClientResource(
            name="test-allocation-01",
            description="test-allocation-01",
            organization="hpc_project-1",
        )
        slurm_client.list_resources.return_value = []
        slurm_client._execute_command.return_value = ""

        processor = OfferingOrderProcessor(OFFERING, self.mock_client)
        processor.process_offering()
        assert erred_response.call_count == 0
        # The method was called twice: for project account and for allocation account
        assert slurm_client.delete_resource.call_count == 2

    def test_soft_delete_zeroes_limits_instead_of_removing(
        self, slurm_client_class: mock.Mock
    ) -> None:
        """When soft_delete is enabled, termination should zero limits instead of deleting the account."""
        setup_common_respx_mocks(
            self.base_url,
            self.waldur_user,
            self.waldur_offering,
            self.waldur_resource,
        )
        respx.post(
            f"{self.base_url}/api/marketplace-orders/{self.order_uuid}/set_state_done/"
        ).respond(200, json={})

        respx.get(
            f"{self.base_url}/api/marketplace-orders/",
            params={"offering_uuid": OFFERING.uuid, "state": ["pending-provider", "executing"]},
        ).respond(200, json=[self.waldur_order])
        respx.get(f"{self.base_url}/api/marketplace-orders/{self.order_uuid}/").respond(
            200, json=self.waldur_order
        )

        slurm_client = slurm_client_class.return_value
        slurm_client.get_resource.return_value = ClientResource(
            name="test-allocation-01",
            description="test-allocation-01",
            organization="hpc_project-1",
        )
        slurm_client._execute_command.return_value = ""

        # Enable soft_delete in offering backend_settings
        soft_delete_settings = dict(OFFERING.backend_settings)
        soft_delete_settings["soft_delete"] = True
        offering_with_soft_delete = OFFERING.model_copy(
            update={"backend_settings": soft_delete_settings},
        )

        processor = OfferingOrderProcessor(offering_with_soft_delete, self.mock_client)
        processor.process_offering()
        # Account should NOT be deleted
        assert slurm_client.delete_resource.call_count == 0
        # Limits should be zeroed
        assert slurm_client.set_resource_limits.call_count == 1


@mock.patch(
    "waldur_site_agent_slurm.backend.SlurmClient",
    autospec=True,
)
class RestoreOrderTest(unittest.TestCase):
    """Test that RESTORE orders are processed like CREATE orders."""

    BASE_URL = "https://waldur.example.com"

    def setUp(self) -> None:
        respx.start()
        self.allocation_uuid = uuid.uuid4().hex
        self.project_uuid = uuid.uuid4().hex
        self.order_uuid = uuid.UUID("3c76f6ea-3482-4cb9-a975-ae0235ba4ac8").hex
        self.resource_uuid = uuid.uuid4().hex
        self.backend_id = "hpc_sample-resource-1"

        self.waldur_order = models.OrderDetails(
            uuid=self.order_uuid,
            type_=RequestTypes.RESTORE,
            resource_name="test-allocation-01",
            project_slug="project-1",
            customer_slug="customer-1",
        ).to_dict()
        self.waldur_user = user_me_api_response(base_url=self.BASE_URL, username="test-user")
        self.waldur_offering = models.Offering(
            uuid=OFFERING.uuid,
            name=OFFERING.name,
            created=datetime(2024, 1, 1, tzinfo=timezone.utc),
            state=OfferingState.ACTIVE,
            type_=MARKETPLACE_SITE_AGENT_OFFERING_TYPE,
            plugin_options=MergedPluginOptions(
                username_generation_policy=UsernameGenerationPolicyEnum.SERVICE_PROVIDER,
            ),
            customer_uuid=uuid.uuid4().hex,
        ).to_dict()
        self.waldur_resource = models.Resource(
            uuid=self.resource_uuid,
            name="sample-resource-1",
            offering_type=MARKETPLACE_SITE_AGENT_OFFERING_TYPE,
            project_slug="project-1",
            customer_slug="customer-1",
            customer_name="test-allocation-01",
            resource_type="Slurm",
            resource_uuid=self.allocation_uuid,
            project_uuid=self.project_uuid,
            slug="sample-resource-1",
            state=ResourceState.CREATING,
            backend_id=self.backend_id,
            offering_plugin_options=ResourceOfferingPluginOptions.from_dict(
                {
                    "account_name_generation_policy": "resource_name",
                    "account_name_prefix": "hpc_",
                }
            ),
            limits=ResourceLimits.from_dict(
                {
                    "cpu": 10,
                    "mem": 20,
                }
            ),
        ).to_dict()
        self.team_member = models.ProjectUser(
            uuid=uuid.uuid4(),
            username="test-offering-user-01",
            url="https://waldur.example.com/api/users/test-offering-user-01/",
            full_name="Test Offering User 01",
            role="admin",
            expiration_time=datetime(2024, 1, 1, tzinfo=timezone.utc),
            offering_user_username="test-offering-user-01",
            offering_user_state=OfferingUserState.OK,
        ).to_dict()
        self.waldur_resource_team = [self.team_member]
        self.waldur_offering_user = models.OfferingUser(
            username="test-offering-user-01",
            user_uuid=self.team_member["uuid"],
            offering_uuid=OFFERING.uuid,
            created=datetime(2024, 1, 1, tzinfo=timezone.utc),
            modified=datetime(2024, 1, 1, tzinfo=timezone.utc),
            state=OfferingUserState.OK,
        ).to_dict()
        self.client_patcher = mock.patch("waldur_site_agent.common.utils.get_client")
        self.mock_get_client = self.client_patcher.start()
        self.mock_client = AuthenticatedClient(
            base_url=self.BASE_URL,
            token=OFFERING.api_token,
            headers={},
        )

    def tearDown(self) -> None:
        respx.stop()
        self.client_patcher.stop()

    def test_restore_recreates_account_with_same_backend_id(
        self, slurm_client_class: mock.Mock
    ) -> None:
        """RESTORE order when soft_delete is disabled: account was hard-deleted,
        should recreate with the same backend_id and re-add users."""
        project_account = "hpc_project-1"
        self.waldur_order.update(
            {
                "uuid": self.order_uuid,
                "state": "pending-provider",
                "type": "Restore",
                "resource_name": "test-allocation-01",
                "project_slug": "project-1",
                "customer_slug": "customer-1",
                "marketplace_resource_uuid": str(self.resource_uuid),
            }
        )
        setup_common_respx_mocks(
            self.BASE_URL,
            self.waldur_user,
            self.waldur_offering,
            self.waldur_resource,
            self.waldur_resource_team,
            self.waldur_offering_user,
        )
        request_order_set_as_error = setup_order_respx_mocks(
            self.BASE_URL, self.order_uuid, self.waldur_order
        )

        slurm_client = setup_slurm_client_mocks(
            slurm_client_class,
            # pull_resource check -> account missing (None), then None for hierarchy checks
            get_resource_side_effect=[None, None, None, None, None],
        )

        processor = OfferingOrderProcessor(OFFERING, self.mock_client)
        processor.process_offering()

        # Order should NOT be set as erred
        assert request_order_set_as_error.call_count == 0

        # Allocation should be created with the ORIGINAL backend_id, not a new one
        slurm_client.create_resource.assert_any_call(
            name=self.backend_id,
            description=account_description(self.waldur_resource),
            organization=project_account,
            parent_name=project_account,
        )

        # User association should be created (post_process_order runs for RESTORE)
        slurm_client.create_association.assert_called_with(
            self.waldur_offering_user["username"], self.backend_id, "root"
        )

    def test_restore_skips_creation_when_account_still_exists(
        self, slurm_client_class: mock.Mock
    ) -> None:
        """RESTORE order when soft_delete was enabled: account still exists,
        should skip creation and complete immediately."""
        self.waldur_order.update(
            {
                "uuid": self.order_uuid,
                "state": "pending-provider",
                "type": "Restore",
                "resource_name": "test-allocation-01",
                "project_slug": "project-1",
                "customer_slug": "customer-1",
                "marketplace_resource_uuid": str(self.resource_uuid),
            }
        )
        setup_common_respx_mocks(
            self.BASE_URL,
            self.waldur_user,
            self.waldur_offering,
            self.waldur_resource,
        )
        request_order_set_as_error = setup_order_respx_mocks(
            self.BASE_URL, self.order_uuid, self.waldur_order
        )

        slurm_client = slurm_client_class.return_value
        # pull_resource returns the existing account (soft_delete preserved it)
        slurm_client.get_resource.return_value = ClientResource(
            name=self.backend_id,
            description="sample-resource-1",
            organization="hpc_project-1",
        )
        slurm_client.get_resource_limits.return_value = {"cpu": 10, "mem": 20}
        slurm_client._execute_command.return_value = ""

        processor = OfferingOrderProcessor(OFFERING, self.mock_client)
        processor.process_offering()

        # Order should NOT be set as erred
        assert request_order_set_as_error.call_count == 0

        # Account exists, so create_resource should NOT be called
        slurm_client.create_resource.assert_not_called()


@mock.patch(
    "waldur_site_agent_slurm.backend.SlurmClient",
    autospec=True,
)
class UpdateOrderTest(unittest.TestCase):
    base_url = "https://waldur.example.com"

    def setUp(self) -> None:
        respx.start()
        self.marketplace_resource_uuid = str(uuid.uuid4())
        self.resource_uuid = uuid.uuid4().hex
        self.project_uuid = uuid.uuid4().hex
        self.order_uuid = uuid.uuid4().hex
        self.backend_id = f"hpc_{self.resource_uuid[:5]}_test-allocation-01"[:34]

        # Create order data
        self.waldur_order = models.OrderDetails(
            uuid=self.order_uuid,
            marketplace_resource_uuid=self.marketplace_resource_uuid,
            resource_name="test-allocation-01",
            type_=RequestTypes.UPDATE,
            limits=OrderDetailsLimits.from_dict(
                {
                    "cpu": 101,
                    "mem": 301,
                }
            ),
            attributes=OrderDetailsAttributes.from_dict(
                {
                    "old_limits": {
                        "cpu": 100,
                        "mem": 300,
                    },
                    "name": "test-allocation-01",
                }
            ),
            state=OrderState.EXECUTING,
            offering_type=MARKETPLACE_SITE_AGENT_OFFERING_TYPE,
            created=datetime(2024, 1, 1, tzinfo=timezone.utc),
        ).to_dict()

        # Create resource data
        self.waldur_resource = models.Resource(
            uuid=self.marketplace_resource_uuid,
            name="test-allocation-01",
            backend_id=self.backend_id,
            resource_uuid=uuid.UUID(self.resource_uuid),
            project_uuid=uuid.UUID(self.project_uuid),
            offering_type=MARKETPLACE_SITE_AGENT_OFFERING_TYPE,
            state=ResourceState.UPDATING,
            limits=ResourceLimits.from_dict(
                {
                    "cpu": 100,
                    "mem": 300,
                }
            ),
            created=datetime(2024, 1, 1, tzinfo=timezone.utc),
        ).to_dict()

        # Create user data
        self.waldur_user = user_me_api_response(base_url=self.base_url, username="test-user")

        # Create offering data
        self.waldur_offering = models.Offering(
            uuid=OFFERING.uuid,
            name=OFFERING.name,
            created=datetime(2024, 1, 1, tzinfo=timezone.utc),
            state=OfferingState.ACTIVE,
            type_=MARKETPLACE_SITE_AGENT_OFFERING_TYPE,
            plugin_options=MergedPluginOptions(
                username_generation_policy=UsernameGenerationPolicyEnum.SERVICE_PROVIDER,
            ),
            customer_uuid=uuid.uuid4().hex,
        ).to_dict()

        self.client_patcher = mock.patch("waldur_site_agent.common.utils.get_client")
        self.mock_get_client = self.client_patcher.start()

        self.mock_client = AuthenticatedClient(
            base_url=self.base_url,
            token=OFFERING.api_token,
            timeout=600,
            headers={},
        )

    def tearDown(self) -> None:
        respx.stop()
        self.client_patcher.stop()

    def test_allocation_limits_update(self, slurm_client_class: mock.Mock) -> None:
        respx.get(f"{self.base_url}/api/users/me/").respond(200, json=self.waldur_user)
        respx.get(f"{self.base_url}/api/marketplace-provider-offerings/{OFFERING.uuid}/").respond(
            200, json=self.waldur_offering
        )
        respx.get(
            f"{self.base_url}/api/marketplace-orders/",
            params={"offering_uuid": OFFERING.uuid, "state": ["pending-provider", "executing"]},
        ).respond(200, json=[self.waldur_order])
        respx.get(f"{self.base_url}/api/marketplace-orders/{self.order_uuid}/").respond(
            200, json=self.waldur_order
        )
        respx.get(
            f"{self.base_url}/api/marketplace-provider-resources/{self.waldur_order['marketplace_resource_uuid']}/"
        ).respond(200, json=self.waldur_resource)
        respx.post(
            f"{self.base_url}/api/marketplace-orders/{self.order_uuid}/set_state_done/"
        ).respond(200, json={})
        erred_response = respx.post(
            f"{self.base_url}/api/marketplace-orders/{self.order_uuid}/set_state_erred/"
        ).respond(200, json={})
        service_provider = ServiceProvider(uuid=uuid.uuid4())
        respx.get(
            f"{self.base_url}/api/marketplace-service-providers/",
            params={"customer_uuid": self.waldur_offering["customer_uuid"]},
        ).respond(200, json=[service_provider.to_dict()])

        slurm_client = slurm_client_class.return_value
        slurm_client.set_resource_limits = mock.Mock()

        processor = OfferingOrderProcessor(OFFERING, self.mock_client)
        processor.process_offering()
        assert slurm_client.set_resource_limits.call_count == 1
        assert erred_response.call_count == 0
        slurm_client.set_resource_limits.assert_called_once_with(
            self.backend_id,
            {
                "cpu": 101 * 60000,
                "mem": 301 * 61440,
            },
        )


@mock.patch(
    "waldur_site_agent_slurm.backend.SlurmClient",
    autospec=True,
)
class DuplicateResourceCreationTest(unittest.TestCase):
    """Tests for DuplicateResourceError handling during resource creation.

    When create_resource_with_id finds that a resource already exists in the backend,
    it raises DuplicateResourceError. The processor's _create_resource_with_uniqueness_check
    method catches this and retries with a modified ID (when retries are enabled).
    """

    BASE_URL = "https://waldur.example.com"

    def setUp(self) -> None:
        respx.start()
        self.resource_uuid = uuid.uuid4().hex
        self.project_uuid = uuid.uuid4().hex
        self.order_uuid = uuid.UUID("2c76f6ea-3482-4cb9-a975-ae0235ba4ac7").hex

        self.waldur_user = user_me_api_response(base_url=self.BASE_URL, username="test-user")

        self.waldur_offering = models.Offering(
            uuid=OFFERING.uuid,
            name=OFFERING.name,
            created=datetime(2024, 1, 1, tzinfo=timezone.utc),
            state=OfferingState.ACTIVE,
            type_=MARKETPLACE_SITE_AGENT_OFFERING_TYPE,
            plugin_options=MergedPluginOptions(
                username_generation_policy=UsernameGenerationPolicyEnum.SERVICE_PROVIDER,
            ),
            customer_uuid=uuid.uuid4().hex,
        ).to_dict()

        self.team_member = models.ProjectUser(
            uuid=uuid.uuid4(),
            username="test-offering-user-01",
            url=f"{self.BASE_URL}/api/users/test-offering-user-01/",
            full_name="Test Offering User 01",
            role="admin",
            expiration_time=datetime(2024, 1, 1, tzinfo=timezone.utc),
            offering_user_username="test-offering-user-01",
            offering_user_state=OfferingUserState.OK,
        ).to_dict()

        self.waldur_offering_user = models.OfferingUser(
            username="test-offering-user-01",
            user_uuid=self.team_member["uuid"],
            offering_uuid=OFFERING.uuid,
            created=datetime(2024, 1, 1, tzinfo=timezone.utc),
            modified=datetime(2024, 1, 1, tzinfo=timezone.utc),
            state=OfferingUserState.OK,
        ).to_dict()

        self.client_patcher = mock.patch("waldur_site_agent.common.utils.get_client")
        self.mock_get_client = self.client_patcher.start()

        self.mock_client = AuthenticatedClient(
            base_url=self.BASE_URL,
            token=OFFERING.api_token,
            headers={},
        )

    def tearDown(self) -> None:
        respx.stop()
        self.client_patcher.stop()

    def _make_waldur_resource(self, offering_plugin_options: dict) -> dict:
        return models.Resource(
            uuid=self.resource_uuid,
            name="sample-resource-1",
            offering_type=MARKETPLACE_SITE_AGENT_OFFERING_TYPE,
            project_slug="project-1",
            customer_slug="customer-1",
            customer_name="test-customer",
            resource_type="Slurm",
            resource_uuid=uuid.uuid4().hex,
            project_uuid=self.project_uuid,
            slug="sample-resource-1",
            state=ResourceState.CREATING,
            offering_plugin_options=ResourceOfferingPluginOptions.from_dict(
                offering_plugin_options
            ),
            limits=ResourceLimits.from_dict({"cpu": 10, "mem": 20}),
        ).to_dict()

    def _make_waldur_order(self) -> dict:
        order = models.OrderDetails(
            uuid=self.order_uuid,
            type_=RequestTypes.CREATE,
            resource_name="test-allocation-01",
            project_slug="project-1",
            customer_slug="customer-1",
        ).to_dict()
        order.update(
            {
                "state": "pending-provider",
                "type": "Create",
                "marketplace_resource_uuid": str(self.resource_uuid),
            }
        )
        return order

    def test_duplicate_resource_no_retry_with_resource_name_policy(
        self, slurm_client_class: mock.Mock
    ) -> None:
        """With resource_name policy and no uniqueness check, max_retries=1.

        DuplicateResourceError on the only attempt results in order marked as erred.
        """
        waldur_resource = self._make_waldur_resource(
            {"account_name_generation_policy": "resource_name", "account_name_prefix": "hpc_"}
        )
        waldur_order = self._make_waldur_order()

        allocation_account = "hpc_sample-resource-1"
        setup_common_respx_mocks(
            self.BASE_URL,
            self.waldur_user,
            self.waldur_offering,
            waldur_resource,
            [self.team_member],
            self.waldur_offering_user,
            allocation_account,
        )
        request_order_set_as_error = setup_order_respx_mocks(
            self.BASE_URL, self.order_uuid, waldur_order
        )

        slurm_client = setup_slurm_client_mocks(slurm_client_class)
        # Allocation account already exists in backend — triggers DuplicateResourceError
        existing_resource = ClientResource(
            name=allocation_account,
            description="sample-resource-1",
            organization="hpc_project-1",
        )
        slurm_client.get_resource.side_effect = (
            lambda name: existing_resource if name == allocation_account else None
        )

        processor = OfferingOrderProcessor(OFFERING, self.mock_client)
        processor.process_offering()

        # With only 1 retry, the error should propagate and order should be marked erred
        assert request_order_set_as_error.call_count == 1
        error_request = request_order_set_as_error.calls[0].request
        assert "all generated names already exist" in error_request.content.decode()

    def test_duplicate_resource_retry_succeeds_with_project_slug_policy(
        self, slurm_client_class: mock.Mock
    ) -> None:
        """With project_slug policy, DuplicateResourceError triggers retry with modified ID.

        First attempt uses 'hpc_project-1' which already exists.
        Retry uses 'hpc_project-1-0' which succeeds.
        """
        waldur_resource = self._make_waldur_resource(
            {"account_name_generation_policy": "project_slug"}
        )
        waldur_order = self._make_waldur_order()

        first_allocation_account = "hpc_project-1"
        retry_allocation_account = "hpc_project-1-0"

        setup_common_respx_mocks(
            self.BASE_URL,
            self.waldur_user,
            self.waldur_offering,
            waldur_resource,
            [self.team_member],
            self.waldur_offering_user,
            retry_allocation_account,
        )
        request_order_set_as_error = setup_order_respx_mocks(
            self.BASE_URL, self.order_uuid, waldur_order
        )

        slurm_client = setup_slurm_client_mocks(slurm_client_class)
        # First allocation ID exists, retry ID does not
        existing_resource = ClientResource(
            name=first_allocation_account,
            description="sample-resource-1",
            organization="hpc_project-1",
        )
        slurm_client.get_resource.side_effect = (
            lambda name: existing_resource if name == first_allocation_account else None
        )

        processor = OfferingOrderProcessor(OFFERING, self.mock_client)
        processor.process_offering()

        # Order should succeed (not erred)
        assert request_order_set_as_error.call_count == 0
        # The successful creation call should use the retry account name
        slurm_client.create_resource.assert_any_call(
            name=retry_allocation_account,
            description=account_description(waldur_resource),
            organization="hpc_project-1",
            parent_name="hpc_project-1",
        )

    def _retry_after_lost_backend_id(
        self, slurm_client_class: mock.Mock, policy: str, account: str
    ) -> None:
        """Process an order whose first set_backend_id call gets a 500 from Waldur."""
        waldur_resource = self._make_waldur_resource({"account_name_generation_policy": policy})
        waldur_order = {**self._make_waldur_order(), "state": "executing"}
        setup_common_respx_mocks(
            self.BASE_URL,
            self.waldur_user,
            self.waldur_offering,
            waldur_resource,
            [self.team_member],
            self.waldur_offering_user,
        )
        set_as_error = setup_order_respx_mocks(self.BASE_URL, self.order_uuid, waldur_order)
        # Same routes as the common mocks, so these replace them.
        resource_url = (
            f"{self.BASE_URL}/api/marketplace-provider-resources/{waldur_resource['uuid']}/"
        )
        respx.get(resource_url).mock(
            side_effect=lambda _request: httpx.Response(200, json=waldur_resource)
        )
        recorded: list[str] = []

        def set_backend_id(request: httpx.Request) -> httpx.Response:
            recorded.append(json.loads(request.content)["backend_id"])
            if len(recorded) == 1:
                return httpx.Response(500)
            waldur_resource["backend_id"] = recorded[-1]
            return httpx.Response(200, json={"status": "OK"})

        respx.post(f"{resource_url}set_backend_id/").mock(side_effect=set_backend_id)

        slurm_client = setup_slurm_client_mocks(slurm_client_class)
        accounts: dict[str, ClientResource] = {}
        slurm_client.get_resource.side_effect = accounts.get
        slurm_client.create_resource.side_effect = (
            lambda name, description, organization, parent_name=None: accounts.update(
                {name: ClientResource(name, description, organization)}
            )
        )

        with mock.patch("waldur_site_agent.common.processors.sleep"):
            OfferingOrderProcessor(OFFERING, self.mock_client).process_offering()

        marker = account_description(waldur_resource)
        assert [a.name for a in accounts.values() if a.description == marker] == [account]
        assert recorded == [account, account]
        done = [call for call in respx.calls if "set_state_done" in str(call.request.url)]
        assert len(done) == 1
        assert set_as_error.call_count == 0
        slurm_client.create_association.assert_called_once_with(
            self.waldur_offering_user["username"], account, "root"
        )

    def test_retried_order_keeps_its_account_with_project_slug_policy(
        self, slurm_client_class: mock.Mock
    ) -> None:
        # hpc_project-1 is the project's own account: both prefixes are hpc_.
        self._retry_after_lost_backend_id(slurm_client_class, "project_slug", "hpc_project-1-0")

    def test_retried_order_keeps_its_account_with_resource_name_policy(
        self, slurm_client_class: mock.Mock
    ) -> None:
        self._retry_after_lost_backend_id(
            slurm_client_class, "resource_name", "hpc_sample-resource-1"
        )

    def test_duplicate_resource_all_retries_exhausted_with_project_slug_policy(
        self, slurm_client_class: mock.Mock
    ) -> None:
        """With project_slug policy, all retries fail with DuplicateResourceError.

        Every generated allocation ID already exists in the backend.
        """
        waldur_resource = self._make_waldur_resource(
            {"account_name_generation_policy": "project_slug"}
        )
        waldur_order = self._make_waldur_order()

        setup_common_respx_mocks(
            self.BASE_URL,
            self.waldur_user,
            self.waldur_offering,
            waldur_resource,
            [self.team_member],
            self.waldur_offering_user,
        )
        request_order_set_as_error = setup_order_respx_mocks(
            self.BASE_URL, self.order_uuid, waldur_order
        )

        slurm_client = setup_slurm_client_mocks(slurm_client_class)
        # All allocation names that start with "hpc_project-1" already exist
        existing_resource = ClientResource(
            name="existing",
            description="existing",
            organization="hpc_project-1",
        )
        slurm_client.get_resource.side_effect = lambda name: (
            existing_resource if name.startswith("hpc_project-1") else None
        )

        processor = OfferingOrderProcessor(OFFERING, self.mock_client)
        processor.process_offering()

        # All retries exhausted — order should be marked as erred
        assert request_order_set_as_error.call_count == 1
        error_request = request_order_set_as_error.calls[0].request
        assert "all generated names already exist" in error_request.content.decode()

    def test_duplicate_resource_retry_with_uniqueness_check_enabled(
        self, slurm_client_class: mock.Mock
    ) -> None:
        """With check_backend_id_uniqueness enabled and resource_name policy,
        max_retries=50 (default). DuplicateResourceError on first attempt, success on retry.
        """
        offering_with_uniqueness = OFFERING.model_copy(
            update={
                "backend_settings": {
                    **OFFERING.backend_settings,
                    "check_backend_id_uniqueness": True,
                },
            }
        )
        waldur_resource = self._make_waldur_resource(
            {"account_name_generation_policy": "resource_name", "account_name_prefix": "hpc_"}
        )
        waldur_order = self._make_waldur_order()

        first_allocation_account = "hpc_sample-resource-1"
        retry_allocation_account = "hpc_project-1-0"

        setup_common_respx_mocks(
            self.BASE_URL,
            self.waldur_user,
            self.waldur_offering,
            waldur_resource,
            [self.team_member],
            self.waldur_offering_user,
            retry_allocation_account,
        )
        request_order_set_as_error = setup_order_respx_mocks(
            self.BASE_URL, self.order_uuid, waldur_order
        )
        # Mock the uniqueness check API — all IDs are unique in Waldur
        respx.post(
            f"{self.BASE_URL}/api/marketplace-provider-offerings/"
            f"{OFFERING.uuid}/check_unique_backend_id/"
        ).respond(200, json={"is_unique": True})

        slurm_client = setup_slurm_client_mocks(slurm_client_class)
        # First allocation ID exists in backend, retry ID does not
        existing_resource = ClientResource(
            name=first_allocation_account,
            description="sample-resource-1",
            organization="hpc_project-1",
        )
        slurm_client.get_resource.side_effect = (
            lambda name: existing_resource if name == first_allocation_account else None
        )

        processor = OfferingOrderProcessor(offering_with_uniqueness, self.mock_client)
        processor.process_offering()

        # Order should succeed
        assert request_order_set_as_error.call_count == 0
        # Retry allocation should be created
        slurm_client.create_resource.assert_any_call(
            name=retry_allocation_account,
            description=account_description(waldur_resource),
            organization="hpc_project-1",
            parent_name="hpc_project-1",
        )
