"""Tests for WaldurClient with mocked waldur_api_client responses."""

import datetime
from unittest.mock import MagicMock, patch
from uuid import UUID

import httpx
import pytest
from waldur_api_client.models.offering_user_state import OfferingUserState
from waldur_api_client.models.order_state import OrderState
from waldur_api_client.types import UNSET

from waldur_site_agent.backend.exceptions import BackendError

from waldur_site_agent_waldur.client import WaldurClient

# Valid test UUIDs
ORDER_UUID = UUID("12345678-1234-1234-1234-123456789abc")
RESOURCE_UUID = UUID("abcdef01-1234-1234-1234-123456789abc")
PROJECT_UUID = UUID("aabbccdd-1234-1234-1234-123456789abc")
USER_UUID = UUID("11223344-1234-1234-1234-123456789abc")


@pytest.fixture()
def client():
    return WaldurClient(
        api_url="https://waldur-b.example.com/api/",
        api_token="test-token",
        offering_uuid="abcdef01-0000-0000-0000-000000000001",
    )


class TestMarketplaceOrders:
    def test_create_marketplace_order(self, client):
        mock_order = MagicMock()
        mock_order.uuid = ORDER_UUID

        with patch(
            "waldur_api_client.api.marketplace_orders.marketplace_orders_create.sync",
            return_value=mock_order,
        ) as mock_create:
            result = client.create_marketplace_order(
                project_url="/api/projects/proj-uuid/",
                offering_url="/api/marketplace-provider-offerings/off-uuid/",
                limits={"cpu": 100, "mem": 200},
                attributes={"name": "test-resource"},
            )

            assert result == mock_order
            mock_create.assert_called_once()

    def test_get_order(self, client):
        mock_order = MagicMock()
        mock_order.state = "done"

        with patch(
            "waldur_api_client.api.marketplace_orders.marketplace_orders_retrieve.sync",
            return_value=mock_order,
        ) as mock_retrieve:
            result = client.get_order(ORDER_UUID)
            assert result == mock_order
            mock_retrieve.assert_called_once()

    def test_poll_order_completion_success(self, client):
        from waldur_api_client.models.order_state import OrderState

        mock_order = MagicMock()
        mock_order.state = OrderState.DONE
        mock_order.marketplace_resource_uuid = RESOURCE_UUID

        with patch.object(client, "get_order", return_value=mock_order):
            result = client.poll_order_completion(
                order_uuid=ORDER_UUID,
                timeout=5,
                interval=1,
            )
            assert result == mock_order

    def test_poll_order_completion_erred(self, client):
        from waldur_api_client.models.order_state import OrderState

        mock_order = MagicMock()
        mock_order.state = OrderState.ERRED
        mock_order.error_message = "Something went wrong"

        with patch.object(client, "get_order", return_value=mock_order):
            with pytest.raises(BackendError, match="erred"):
                client.poll_order_completion(
                    order_uuid=ORDER_UUID,
                    timeout=5,
                    interval=1,
                )

    def test_poll_order_completion_timeout(self, client):
        from waldur_api_client.models.order_state import OrderState

        mock_order = MagicMock()
        mock_order.state = OrderState.EXECUTING

        with patch.object(client, "get_order", return_value=mock_order):
            with pytest.raises(BackendError, match="timed out"):
                client.poll_order_completion(
                    order_uuid=ORDER_UUID,
                    timeout=2,
                    interval=1,
                )


class TestProjectOperations:
    def _make_b_project(self):
        project = MagicMock()
        project.uuid = PROJECT_UUID
        project.url = "/api/projects/proj-uuid/"
        project.name = "Test Project"
        project.description = "desc"
        project.oecd_fos_2007_code = None
        project.is_industry = False
        project.science_sub_domain_code = None
        return project

    def test_find_project_by_backend_id_found(self, client):
        with patch(
            "waldur_api_client.api.projects.projects_list.sync",
            return_value=[self._make_b_project()],
        ) as mock_list:
            result = client.find_project_by_backend_id("customer_project")

        assert result is not None
        assert result["name"] == "Test Project"
        assert mock_list.call_args.kwargs["backend_id"] == "customer_project"

    def test_find_project_by_backend_id_not_found(self, client):
        with patch(
            "waldur_api_client.api.projects.projects_list.sync",
            return_value=[],
        ):
            result = client.find_project_by_backend_id("nonexistent")
            assert result is None

    def test_find_project_by_backend_id_caches_within_cycle(self, client):
        with patch(
            "waldur_api_client.api.projects.projects_list.sync",
            return_value=[self._make_b_project()],
        ) as mock_list:
            first = client.find_project_by_backend_id("customer_project")
            second = client.find_project_by_backend_id("customer_project")

        assert first == second
        mock_list.assert_called_once()

    def test_find_project_cache_invalidated_after_update(self, client):
        with (
            patch(
                "waldur_api_client.api.projects.projects_list.sync",
                return_value=[self._make_b_project()],
            ) as mock_list,
            patch(
                "waldur_api_client.api.projects.projects_partial_update.sync",
                return_value=MagicMock(),
            ),
        ):
            client.find_project_by_backend_id("customer_project")
            client.update_project(str(PROJECT_UUID), description="new")
            client.find_project_by_backend_id("customer_project")

        assert mock_list.call_count == 2

    def test_find_science_sub_domain_by_code_found(self, client):
        target_uuid = UUID("33333333-3333-3333-3333-333333333333")
        other_sub_domain = MagicMock()
        other_sub_domain.code = "1.1"
        other_sub_domain.uuid = UUID("11111111-1111-1111-1111-111111111111")
        matching_sub_domain = MagicMock()
        matching_sub_domain.code = "1.2"
        matching_sub_domain.uuid = target_uuid

        with patch("waldur_site_agent_waldur.client.science_sub_domains_list") as mock_list:
            mock_list.sync_all.return_value = [other_sub_domain, matching_sub_domain]
            result = client.find_science_sub_domain_by_code("1.2")

        assert result == target_uuid
        mock_list.sync_all.assert_called_once_with(client=client._api_client)

    def test_find_science_sub_domain_by_code_not_found(self, client):
        other_sub_domain = MagicMock()
        other_sub_domain.code = "1.1"
        other_sub_domain.uuid = UUID("11111111-1111-1111-1111-111111111111")

        with patch("waldur_site_agent_waldur.client.science_sub_domains_list") as mock_list:
            mock_list.sync_all.return_value = [other_sub_domain]
            result = client.find_science_sub_domain_by_code("9.9")

        assert result is None

    def test_find_or_create_project_existing(self, client):
        existing_project = {
            "uuid": "proj-uuid",
            "url": "/api/projects/proj-uuid/",
            "name": "Existing",
            "description": "",
        }

        with patch.object(
            client, "find_project_by_backend_id", return_value=existing_project
        ):
            result = client.find_or_create_project(
                customer_url="/api/customers/cust-uuid/",
                name="New Project",
                backend_id="test_backend_id",
            )
            assert result["uuid"] == "proj-uuid"

    def test_find_or_create_project_creates_new(self, client):
        new_project = {
            "uuid": "new-proj-uuid",
            "url": "/api/projects/new-proj-uuid/",
            "name": "New Project",
        }

        with (
            patch.object(client, "find_project_by_backend_id", return_value=None),
            patch.object(client, "create_project", return_value=new_project),
        ):
            result = client.find_or_create_project(
                customer_url="/api/customers/cust-uuid/",
                name="New Project",
                backend_id="test_backend_id",
                description="A test project",
            )
            assert result["uuid"] == "new-proj-uuid"
            client.create_project.assert_called_once_with(
                "/api/customers/cust-uuid/",
                "New Project",
                "test_backend_id",
                "A test project",
                None,
            )

    def test_find_or_create_project_updates_description(self, client):
        existing_project = {
            "uuid": "proj-uuid",
            "url": "/api/projects/proj-uuid/",
            "name": "Existing",
            "description": "Old description",
        }
        updated_project = {
            "uuid": "proj-uuid",
            "url": "/api/projects/proj-uuid/",
            "name": "Existing",
            "description": "New description",
        }

        with (
            patch.object(
                client, "find_project_by_backend_id", return_value=existing_project
            ),
            patch.object(client, "update_project", return_value=updated_project),
        ):
            result = client.find_or_create_project(
                customer_url="/api/customers/cust-uuid/",
                name="Existing",
                backend_id="test_backend_id",
                description="New description",
            )
            assert result["description"] == "New description"
            client.update_project.assert_called_once_with("proj-uuid", "New description")

    def test_find_or_create_project_skips_update_when_description_matches(self, client):
        existing_project = {
            "uuid": "proj-uuid",
            "url": "/api/projects/proj-uuid/",
            "name": "Existing",
            "description": "Same description",
        }

        with (
            patch.object(
                client, "find_project_by_backend_id", return_value=existing_project
            ),
            patch.object(client, "update_project") as mock_update,
        ):
            result = client.find_or_create_project(
                customer_url="/api/customers/cust-uuid/",
                name="Existing",
                backend_id="test_backend_id",
                description="Same description",
            )
            assert result["uuid"] == "proj-uuid"
            mock_update.assert_not_called()


class TestProjectEndDate:
    def test_get_project_by_backend_id_found(self, client):
        mock_project = MagicMock()
        with patch(
            "waldur_api_client.api.projects.projects_list.sync",
            return_value=[mock_project],
        ) as mock_list:
            result = client.get_project_by_backend_id("customer_project")
            assert result is mock_project
            assert mock_list.call_args.kwargs["backend_id"] == "customer_project"

    def test_get_project_by_backend_id_not_found(self, client):
        with patch(
            "waldur_api_client.api.projects.projects_list.sync",
            return_value=[],
        ):
            assert client.get_project_by_backend_id("nonexistent") is None

    def test_get_project_by_backend_id_caches_within_cycle(self, client):
        mock_project = MagicMock()
        with patch(
            "waldur_api_client.api.projects.projects_list.sync",
            return_value=[mock_project],
        ) as mock_list:
            first = client.get_project_by_backend_id("customer_project")
            second = client.get_project_by_backend_id("customer_project")

        assert first is mock_project
        assert second is mock_project
        mock_list.assert_called_once()

    def test_set_project_end_date(self, client):
        import datetime

        with patch(
            "waldur_api_client.api.projects.projects_partial_update.sync"
        ) as mock_update:
            client.set_project_end_date(PROJECT_UUID, datetime.date(2025, 6, 1))
            mock_update.assert_called_once()
            call_kwargs = mock_update.call_args.kwargs
            assert call_kwargs["uuid"] == PROJECT_UUID
            assert call_kwargs["body"].end_date == datetime.date(2025, 6, 1)

    def test_create_project_with_end_date(self, client):
        import datetime

        with patch("waldur_api_client.api.projects.projects_create.sync") as mock_create:
            client.create_project(
                customer_url="/api/customers/cust-uuid/",
                name="P",
                backend_id="cust_proj",
                end_date=datetime.date(2025, 12, 31),
            )
            assert (
                mock_create.call_args.kwargs["body"].end_date
                == datetime.date(2025, 12, 31)
            )

    def test_create_project_without_end_date_is_unset(self, client):
        from waldur_api_client.types import UNSET

        with patch("waldur_api_client.api.projects.projects_create.sync") as mock_create:
            client.create_project(
                customer_url="/api/customers/cust-uuid/",
                name="P",
                backend_id="cust_proj",
            )
            assert mock_create.call_args.kwargs["body"].end_date is UNSET


class TestUserResolution:
    def test_resolve_user_by_cuid(self, client):
        mock_result = MagicMock()
        mock_result.uuid = USER_UUID

        with patch(
            "waldur_api_client.api.remote_eduteams.remote_eduteams.sync",
            return_value=mock_result,
        ):
            result = client.resolve_user_by_cuid("user-cuid-123")
            assert result == USER_UUID

    def test_resolve_user_by_cuid_not_found(self, client):
        with patch(
            "waldur_api_client.api.remote_eduteams.remote_eduteams.sync",
            side_effect=Exception("Not found"),
        ):
            result = client.resolve_user_by_cuid("nonexistent-cuid")
            assert result is None

    def test_resolve_user_via_identity_bridge(self, client):
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "uuid": str(USER_UUID),
            "created": False,
            "updated_fields": [],
        }
        mock_response.raise_for_status = MagicMock()

        with patch.object(
            client._api_client.get_httpx_client(),
            "post",
            return_value=mock_response,
        ):
            result = client.resolve_user_via_identity_bridge("user-cuid", "isd:test")
            assert result == USER_UUID

    def test_resolve_user_via_identity_bridge_error(self, client):
        with patch.object(
            client._api_client.get_httpx_client(),
            "post",
            side_effect=Exception("Connection error"),
        ):
            result = client.resolve_user_via_identity_bridge("user-cuid", "isd:test")
            assert result is None

    def test_resolve_user_via_identity_bridge_with_attributes(self, client):
        """Attributes are merged into the identity bridge POST payload."""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {"uuid": str(USER_UUID)}
        mock_response.raise_for_status = MagicMock()

        with patch.object(
            client._api_client.get_httpx_client(),
            "post",
            return_value=mock_response,
        ) as mock_post:
            attrs = {"email": "sz@example.com", "first_name": "S"}
            result = client.resolve_user_via_identity_bridge(
                "user-cuid", "isd:test", attributes=attrs,
            )
            assert result == USER_UUID
            mock_post.assert_called_once_with(
                "/api/identity-bridge/",
                json={
                    "username": "user-cuid",
                    "source": "isd:test",
                    "email": "sz@example.com",
                    "first_name": "S",
                },
            )


class TestBaseClientMethods:
    def test_list_resources(self, client):
        mock_resource = MagicMock()
        mock_resource.uuid = RESOURCE_UUID
        mock_resource.name = "Test Resource"
        mock_resource.project_uuid = PROJECT_UUID

        with patch.object(
            client, "list_marketplace_resources", return_value=[mock_resource]
        ):
            result = client.list_resources()
            assert len(result) == 1
            assert result[0].name == str(RESOURCE_UUID)

    def test_get_resource_found(self, client):
        mock_resource = MagicMock()
        mock_resource.uuid = RESOURCE_UUID
        mock_resource.name = "Test Resource"
        mock_resource.project_uuid = PROJECT_UUID

        with patch.object(
            client, "get_marketplace_resource", return_value=mock_resource
        ):
            result = client.get_resource(str(RESOURCE_UUID))
            assert result is not None
            assert result.description == "Test Resource"

    def test_get_resource_not_found(self, client):
        with patch.object(
            client, "get_marketplace_resource", side_effect=Exception("Not found")
        ):
            result = client.get_resource("nonexistent-uuid")
            assert result is None

    def test_list_resource_users(self, client):
        mock_member = MagicMock()
        mock_member.username = "user1"

        with patch.object(client, "get_resource_team", return_value=[mock_member]):
            result = client.list_resource_users(str(RESOURCE_UUID))
            assert result == ["user1"]

    def test_list_marketplace_orders(self, client):
        with patch(
            "waldur_site_agent_waldur.client.marketplace_orders_list.sync",
            return_value=[],
        ) as mock_list:
            result = client.list_marketplace_orders(
                offering_uuid=ORDER_UUID,
                page_size=1,
            )
            assert result == []
            mock_list.assert_called_once_with(
                client=client._api_client,
                offering_uuid=ORDER_UUID,
                page_size=1,
                state=UNSET,
            )

    def test_ping_success(self, client):
        with (
            patch.object(client, "list_marketplace_resources", return_value=[]),
            patch.object(client, "list_marketplace_orders", return_value=[]),
        ):
            assert client.ping() is True

    def test_ping_failure_on_resources(self, client):
        with patch.object(
            client,
            "list_marketplace_resources",
            side_effect=Exception("Connection refused"),
        ):
            assert client.ping() is False

    def test_ping_failure_on_orders(self, client):
        with (
            patch.object(client, "list_marketplace_resources", return_value=[]),
            patch.object(
                client,
                "list_marketplace_orders",
                side_effect=Exception("Connection refused"),
            ),
        ):
            assert client.ping() is False

    def test_get_offering_url(self, client):
        url = client.get_offering_url()
        assert "marketplace-public-offerings" in url
        assert "abcdef01000000000000000000000001" in url

    def test_get_customer_url(self, client):
        url = client.get_customer_url("aabbccdd-1234-1234-1234-123456789abc")
        assert "customers/aabbccdd12341234123412345678" in url

    def test_url_no_double_api_prefix(self, client):
        """URL helpers must not produce /api/api/ when api_url ends with /api/."""
        customer_url = client.get_customer_url("aabbccdd-1234-1234-1234-123456789abc")
        project_url = client.get_project_url("aabbccdd-1234-1234-1234-123456789abc")
        offering_url = client.get_offering_url()
        for url in (customer_url, project_url, offering_url):
            assert "/api/api/" not in url, f"Double /api/ prefix in {url}"
            assert url.startswith("https://waldur-b.example.com/api/")

    def test_url_no_double_api_without_trailing_slash(self):
        """URL helpers work when api_url lacks a trailing slash."""
        c = WaldurClient(
            api_url="https://host.example.com/api",
            api_token="t",
            offering_uuid="abcdef01-0000-0000-0000-000000000001",
        )
        assert "/api/api/" not in c.get_customer_url("aabb0000-0000-0000-0000-000000000000")


@pytest.mark.parametrize(
    ("token", "expected"),
    [("test-token", "Token test-token"), ("w_1789000000_abc", "Bearer w_1789000000_abc")],
)
def test_api_client_sends_token_with_matching_scheme(token, expected):
    """A personal access token for Waldur B is sent as Bearer, an API token as Token."""
    c = WaldurClient(
        api_url="https://waldur-b.example.com/api/",
        api_token=token,
        offering_uuid="abcdef01-0000-0000-0000-000000000001",
    )
    assert c._api_client.get_httpx_client().headers["Authorization"] == expected


class TestIdentityBridgePayloadFiltering:
    """Empty/None attribute values must be stripped before POSTing."""

    def test_empty_values_filtered(self, client):
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {"uuid": str(USER_UUID)}
        mock_response.raise_for_status = MagicMock()

        with patch.object(
            client._api_client.get_httpx_client(),
            "post",
            return_value=mock_response,
        ) as mock_post:
            client.resolve_user_via_identity_bridge(
                "user-cuid",
                "isd:test",
                attributes={
                    "email": "a@b.com",
                    "identity_source": "",
                    "affiliations": [],
                    "phone_number": None,
                },
            )
            payload = mock_post.call_args[1]["json"]
            assert payload == {
                "username": "user-cuid",
                "source": "isd:test",
                "email": "a@b.com",
            }

    def test_none_attributes_skipped(self, client):
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {"uuid": str(USER_UUID)}
        mock_response.raise_for_status = MagicMock()

        with patch.object(
            client._api_client.get_httpx_client(),
            "post",
            return_value=mock_response,
        ) as mock_post:
            client.resolve_user_via_identity_bridge(
                "user-cuid", "isd:test", attributes=None,
            )
            payload = mock_post.call_args[1]["json"]
            assert payload == {"username": "user-cuid", "source": "isd:test"}


class TestSetResourceEndDate:
    def test_set_resource_end_date(self, client):
        import datetime

        with patch(
            "waldur_api_client.api.marketplace_resources."
            "marketplace_resources_set_end_date.sync_detailed"
        ) as mock_set:
            client.set_resource_end_date(RESOURCE_UUID, datetime.date(2025, 6, 1))
            mock_set.assert_called_once()
            call_kwargs = mock_set.call_args.kwargs
            assert call_kwargs["uuid"] == RESOURCE_UUID
            assert call_kwargs["body"].end_date == datetime.date(2025, 6, 1)

    def test_set_resource_end_date_clear(self, client):
        with patch(
            "waldur_api_client.api.marketplace_resources."
            "marketplace_resources_set_end_date.sync_detailed"
        ) as mock_set:
            client.set_resource_end_date(RESOURCE_UUID, None)
            mock_set.assert_called_once()
            assert mock_set.call_args.kwargs["body"].end_date is None


class TestListFilters:
    """The query each listing sends: the filters given, and nothing for the others."""

    @pytest.mark.parametrize(
        ("call", "query"),
        [
            pytest.param(lambda c: c.list_marketplace_resources(), {}, id="resources"),
            pytest.param(
                lambda c: c.list_marketplace_resources(offering_uuid=RESOURCE_UUID),
                {"offering_uuid": [str(RESOURCE_UUID)]},
                id="resources of an offering",
            ),
            pytest.param(lambda c: c.list_marketplace_orders(), {}, id="orders"),
            pytest.param(
                lambda c: c.list_marketplace_orders(
                    offering_uuid=RESOURCE_UUID, page_size=1, state=[OrderState.DONE]
                ),
                {"offering_uuid": [str(RESOURCE_UUID)], "page_size": ["1"], "state": ["done"]},
                id="orders with every filter",
            ),
            pytest.param(
                lambda c: c.list_offering_users(
                    str(RESOURCE_UUID), state=[OfferingUserState.OK]
                ),
                {
                    "offering_uuid": [str(RESOURCE_UUID)],
                    "is_restricted": ["false"],
                    "state": ["OK"],
                },
                id="offering users",
            ),
            pytest.param(
                lambda c: c.get_component_user_usages(
                    RESOURCE_UUID, datetime.date(2026, 12, 1)
                ),
                {
                    "resource_uuid": [str(RESOURCE_UUID)],
                    "component_usage__billing_period": ["2026-12-01"],
                },
                id="user usages of a month",
            ),
            pytest.param(
                lambda c: c.resolve_user_by_field("a@example.com", "email"),
                {"email": ["a@example.com"], "field": ["uuid", "email"]},
                id="user by email",
            ),
            pytest.param(
                lambda c: c.resolve_user_by_field("alice", "username"),
                {"username": ["alice"]},
                id="user by username",
            ),
        ],
    )
    def test_query(self, client, call, query):
        requests = []

        def respond(request):
            requests.append(request)
            return httpx.Response(200, json=[])

        transport = httpx.MockTransport(respond)
        client._api_client.set_httpx_client(
            httpx.Client(base_url="https://waldur-b.example.com", transport=transport)
        )

        call(client)

        params = requests[0].url.params
        sent = {key: params.get_list(key) for key in params if key != "page"}
        if "page_size" not in query:
            sent.pop("page_size", None)  # sync_all adds its own
        assert sent == query


class TestPagination:
    """Waldur B serves 10 items a page unless asked for more, and at most 300."""

    ITEM_COUNT = 250

    @pytest.fixture()
    def requests(self, client):
        """Serve ITEM_COUNT items to every listing, a page at a time like Waldur does."""
        received = []

        def respond(request):
            received.append(request)
            params = request.url.params
            page = int(params.get("page", 1))
            page_size = min(int(params.get("page_size", 10)), 300)
            start = (page - 1) * page_size
            numbers = range(self.ITEM_COUNT)[start : start + page_size]
            headers = {}
            if start + page_size < self.ITEM_COUNT:
                next_url = request.url.copy_set_param("page", page + 1)
                headers["Link"] = f'<{next_url}>; rel="next"'
            return httpx.Response(200, json=[self._item(n) for n in numbers], headers=headers)

        client._api_client.set_httpx_client(
            httpx.Client(
                base_url="https://waldur-b.example.com", transport=httpx.MockTransport(respond)
            )
        )
        return received

    @staticmethod
    def _item(number):
        """Return what the tests read of a resource, an order and a project user."""
        return {
            "uuid": str(UUID(int=number)),
            "user_uuid": str(UUID(int=number)),
            "role_name": "PROJECT.ADMIN",
        }

    @property
    def _all_uuids(self):
        return [str(UUID(int=n)) for n in range(self.ITEM_COUNT)]

    def test_list_resources(self, client, requests):
        assert [r.name for r in client.list_resources()] == self._all_uuids
        for request in requests:
            assert request.url.params["offering_uuid"] == client.offering_uuid

    def test_list_marketplace_orders(self, client, requests):
        orders = client.list_marketplace_orders(offering_uuid=RESOURCE_UUID)
        assert [str(order.uuid) for order in orders] == self._all_uuids

    def test_list_project_users(self, client, requests):
        users = client.list_project_users(PROJECT_UUID)
        assert [str(user.user_uuid) for user in users] == self._all_uuids

    def test_ping_requests_one_item_of_each_listing(self, client, requests):
        assert client.ping() is True
        assert [(r.url.path, r.url.params["page_size"]) for r in requests] == [
            ("/api/marketplace-resources/", "1"),
            ("/api/marketplace-orders/", "1"),
        ]


class TestExactLookups:
    """Waldur B filters users by email and roles by name as substrings, ignoring case."""

    @pytest.fixture()
    def serve(self, client):
        """Return a function that sets the items Waldur B has, filtered and paged like there."""

        def serve(items):
            def respond(request):
                params = request.url.params
                matches = [
                    item
                    for item in items
                    if all(
                        params[key].lower() in item[key].lower()
                        for key in ("email", "name")
                        if key in params
                    )
                ]
                page = int(params.get("page", 1))
                page_size = int(params.get("page_size", 10))
                start = (page - 1) * page_size
                headers = {}
                if start + page_size < len(matches):
                    next_url = request.url.copy_set_param("page", page + 1)
                    headers["Link"] = f'<{next_url}>; rel="next"'
                return httpx.Response(
                    200, json=matches[start : start + page_size], headers=headers
                )

            client._api_client.set_httpx_client(
                httpx.Client(
                    base_url="https://waldur-b.example.com",
                    transport=httpx.MockTransport(respond),
                )
            )

        return serve

    @staticmethod
    def _user(number, email):
        return {"uuid": str(UUID(int=number)), "email": email}

    @staticmethod
    def _role(number, name, content_type="project"):
        return {"uuid": str(UUID(int=number)), "name": name, "content_type": content_type}

    def test_email_of_another_user_contains_the_email(self, client, serve):
        serve([self._user(1, "joann@example.com"), self._user(2, "ann@example.com")])
        assert client.resolve_user_by_field("ann@example.com", "email") == UUID(int=2)

    def test_email_match_on_a_later_page(self, client, serve):
        others = [self._user(n, f"{n}ann@example.com") for n in range(1, 251)]
        serve([*others, self._user(251, "ann@example.com")])
        assert client.resolve_user_by_field("ann@example.com", "email") == UUID(int=251)

    def test_email_case_is_ignored(self, client, serve):
        serve([self._user(1, "Ann@Example.com")])
        assert client.resolve_user_by_field("aNN@example.com", "email") == UUID(int=1)

    def test_email_without_exact_match_is_not_found(self, client, serve):
        serve([self._user(1, "joann@example.com")])
        assert client.resolve_user_by_field("ann@example.com", "email") is None

    def test_email_shared_by_several_users_is_not_resolved(self, client, serve, caplog):
        serve([self._user(1, "ann@example.com"), self._user(2, "ANN@example.com")])
        assert client.resolve_user_by_field("ann@example.com", "email") is None
        assert "2 users on Waldur B have it" in caplog.text

    def test_role_name_contained_in_another(self, client, serve):
        serve([self._role(1, "LEAD PROJECT.ADMIN"), self._role(2, "PROJECT.ADMIN")])
        assert client._get_role_uuid("PROJECT.ADMIN") == str(UUID(int=2))

    def test_role_match_on_a_later_page(self, client, serve):
        others = [self._role(n, f"{n} PROJECT.ADMIN") for n in range(1, 251)]
        serve([*others, self._role(251, "PROJECT.ADMIN")])
        assert client._get_role_uuid("PROJECT.ADMIN") == str(UUID(int=251))

    def test_role_of_the_same_name_in_another_scope(self, client, serve):
        serve([self._role(1, "Reader", "customer"), self._role(2, "Reader")])
        assert client._get_role_uuid("Reader") == str(UUID(int=2))

    @pytest.mark.parametrize("name", ["PROJECT.ADMINISTRATOR", "project.admin"])
    def test_role_without_exact_match_is_not_found(self, client, serve, name):
        serve([self._role(1, name)])
        with pytest.raises(ValueError, match="Role PROJECT.ADMIN not found"):
            client._get_role_uuid("PROJECT.ADMIN")
