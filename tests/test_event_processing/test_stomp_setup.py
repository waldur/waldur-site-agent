"""Tests for STOMP subscription setup functionality."""

import json
import unittest
import uuid
from unittest import mock

import httpx
from waldur_api_client import AuthenticatedClient
from waldur_api_client.errors import UnexpectedStatus
from waldur_api_client.models import AgentIdentity, ObservableObjectTypeEnum

from waldur_site_agent.common import structures as common_structures
from waldur_site_agent.common.structures import UnifiedQueue
from waldur_site_agent.event_processing import utils


class TestDetermineObjectTypes(unittest.TestCase):
    """Tests for _determine_observable_object_types function."""

    def test_all_features_enabled(self):
        """Test returns all object types when all features are enabled."""
        offering = common_structures.Offering(
            name="test-offering",
            waldur_offering_uuid="test-uuid",
            waldur_api_url="https://example.com/api/",
            waldur_api_token="token",
            backend_type="slurm",
            order_processing_backend="slurm",
            membership_sync_backend="slurm",
            resource_import_enabled=True,
            backend_settings={"periodic_limits": {"enabled": True}},
        )

        result = utils._determine_observable_object_types(offering)

        expected = [
            ObservableObjectTypeEnum.ORDER,
            ObservableObjectTypeEnum.RESOURCE_API_KEY_ROTATION,
            ObservableObjectTypeEnum.USER_ROLE,
            ObservableObjectTypeEnum.RESOURCE,
            ObservableObjectTypeEnum.SERVICE_ACCOUNT,
            ObservableObjectTypeEnum.COURSE_ACCOUNT,
            ObservableObjectTypeEnum.OFFERING_USER,
            ObservableObjectTypeEnum.OFFERING_RESOURCES_SYNC,
            ObservableObjectTypeEnum.IMPORTABLE_RESOURCES,
            ObservableObjectTypeEnum.RESOURCE_PERIODIC_LIMITS,
        ]
        self.assertEqual(result, expected)

    def test_only_order_processing(self):
        """Test returns only ORDER when only order processing is enabled."""
        offering = common_structures.Offering(
            name="test-offering",
            waldur_offering_uuid="test-uuid",
            waldur_api_url="https://example.com/api/",
            waldur_api_token="token",
            backend_type="slurm",
            order_processing_backend="slurm",
        )

        result = utils._determine_observable_object_types(offering)

        self.assertEqual(
            result,
            [
                ObservableObjectTypeEnum.ORDER,
                ObservableObjectTypeEnum.RESOURCE_API_KEY_ROTATION,
            ],
        )

    def test_only_membership_sync(self):
        """Test returns membership types when only membership sync is enabled."""
        offering = common_structures.Offering(
            name="test-offering",
            waldur_offering_uuid="test-uuid",
            waldur_api_url="https://example.com/api/",
            waldur_api_token="token",
            backend_type="slurm",
            membership_sync_backend="slurm",
        )

        result = utils._determine_observable_object_types(offering)

        expected = [
            ObservableObjectTypeEnum.USER_ROLE,
            ObservableObjectTypeEnum.RESOURCE,
            ObservableObjectTypeEnum.SERVICE_ACCOUNT,
            ObservableObjectTypeEnum.COURSE_ACCOUNT,
            ObservableObjectTypeEnum.OFFERING_USER,
            ObservableObjectTypeEnum.OFFERING_RESOURCES_SYNC,
        ]
        self.assertEqual(result, expected)

    def test_periodic_limits_enabled(self):
        """Test includes RESOURCE_PERIODIC_LIMITS when periodic limits enabled."""
        offering = common_structures.Offering(
            name="test-offering",
            waldur_offering_uuid="test-uuid",
            waldur_api_url="https://example.com/api/",
            waldur_api_token="token",
            backend_type="slurm",
            order_processing_backend="slurm",
            backend_settings={"periodic_limits": {"enabled": True}},
        )

        result = utils._determine_observable_object_types(offering)

        self.assertIn(ObservableObjectTypeEnum.RESOURCE_PERIODIC_LIMITS, result)
        self.assertIn(ObservableObjectTypeEnum.ORDER, result)

    def test_no_features_enabled(self):
        """Test returns empty list when no features are enabled."""
        offering = common_structures.Offering(
            name="test-offering",
            waldur_offering_uuid="test-uuid",
            waldur_api_url="https://example.com/api/",
            waldur_api_token="token",
            backend_type="slurm",
        )

        result = utils._determine_observable_object_types(offering)

        self.assertEqual(result, [])


class TestRegisterIdentity(unittest.TestCase):
    """Tests for _register_agent_identity function."""

    def setUp(self) -> None:
        """Set up test fixtures."""
        self.offering = common_structures.Offering(
            name="test-offering",
            waldur_offering_uuid="test-offering-uuid",
            waldur_api_url="https://waldur.example.com/api/",
            waldur_api_token="test_token",
            backend_type="slurm",
            order_processing_backend="slurm",
        )
        self.waldur_rest_client = AuthenticatedClient(
            base_url="https://waldur.example.com",
            token="test_token",
            headers={},
        )
        self.mock_identity = mock.Mock(spec=AgentIdentity)
        self.mock_identity.uuid = uuid.uuid4()
        self.mock_identity.name = f"agent-{self.offering.waldur_offering_uuid}"

    @mock.patch(
        "waldur_site_agent.event_processing.utils.agent_identity_management.AgentIdentityManager"
    )
    def test_successful_registration(self, mock_manager_class):
        """Test successful agent identity registration."""
        # Setup mock
        mock_manager = mock_manager_class.return_value
        mock_manager.register_identity.return_value = self.mock_identity

        # Call function
        result = utils._register_agent_identity(self.offering, self.waldur_rest_client)

        # Verify
        self.assertIsNotNone(result)
        identity, manager = result
        self.assertEqual(identity, self.mock_identity)
        self.assertEqual(manager, mock_manager)
        mock_manager_class.assert_called_once_with(self.offering, self.waldur_rest_client)
        mock_manager.register_identity.assert_called_once_with(
            f"agent-{self.offering.waldur_offering_uuid}"
        )

    @mock.patch(
        "waldur_site_agent.event_processing.utils.agent_identity_management.AgentIdentityManager"
    )
    def test_api_error_returns_none(self, mock_manager_class):
        """Test returns None when API call fails with UnexpectedStatus."""
        # Setup mock to raise UnexpectedStatus
        mock_manager = mock_manager_class.return_value
        mock_manager.register_identity.side_effect = UnexpectedStatus(
            500, b"API Error", "https://test.com/api/"
        )

        # Call function
        result = utils._register_agent_identity(self.offering, self.waldur_rest_client)

        # Verify
        self.assertIsNone(result)
        mock_manager.register_identity.assert_called_once()

    @mock.patch(
        "waldur_site_agent.event_processing.utils.agent_identity_management.AgentIdentityManager"
    )
    def test_timeout_returns_none(self, mock_manager_class):
        """Test returns None when API call times out."""
        # Setup mock to raise TimeoutException
        mock_manager = mock_manager_class.return_value
        mock_manager.register_identity.side_effect = httpx.TimeoutException("Timeout")

        # Call function
        result = utils._register_agent_identity(self.offering, self.waldur_rest_client)

        # Verify
        self.assertIsNone(result)
        mock_manager.register_identity.assert_called_once()


class TestSetupUnifiedConnection(unittest.TestCase):
    """Tests for _setup_unified_stomp_connection (one register_queue + one connection)."""

    def setUp(self) -> None:
        """Set up test fixtures."""
        self.offering = common_structures.Offering(
            name="test-offering",
            waldur_offering_uuid="test-offering-uuid",
            waldur_api_url="https://waldur.example.com/api/",
            waldur_api_token="test_token",
            backend_type="slurm",
            order_processing_backend="slurm",
            stomp_ws_host="stomp.example.com",
            stomp_ws_port=443,
            stomp_ws_path="/rmqws-stomp",
        )
        self.mock_identity = mock.Mock(spec=AgentIdentity)
        self.mock_identity.uuid = uuid.uuid4()
        self.mock_identity.name = f"agent-{self.offering.waldur_offering_uuid}"
        self.mock_identity.user_uuid = uuid.uuid4()

        self.unified_queue = UnifiedQueue(
            queue_name=f"consumer_{uuid.uuid4().hex}",
            rmq_username=uuid.uuid4().hex,
            vhost=uuid.uuid4().hex,
            observable_object_types=["order", "user_role"],
            agent_identity_uuid=self.mock_identity.uuid.hex,
        )
        self.mock_identity_manager = mock.Mock()
        self.object_types = [
            ObservableObjectTypeEnum.ORDER,
            ObservableObjectTypeEnum.USER_ROLE,
        ]
        utils._reported_queue_refusals.clear()
        self.addCleanup(utils._reported_queue_refusals.clear)

    @mock.patch("waldur_site_agent.event_processing.utils.EventSubscriptionManager")
    def test_successful_unified_setup(self, mock_esm_class):
        """One register_queue + one connection -> (connection, unified_queue, offering)."""
        self.mock_identity_manager.register_queue.return_value = self.unified_queue
        mock_connection = mock.Mock()
        mock_esm = mock_esm_class.return_value
        mock_esm.setup_stomp_connection.return_value = mock_connection
        mock_esm.start_stomp_connection.return_value = True

        result = utils._setup_unified_stomp_connection(
            self.offering,
            self.mock_identity,
            self.mock_identity_manager,
            "test-agent",
            self.object_types,
        )

        self.assertIsNotNone(result)
        self.assertEqual(result[0], mock_connection)
        self.assertEqual(result[1], self.unified_queue)
        self.assertEqual(result[2], self.offering)
        # register_queue called ONCE with the full type list (not per-type).
        self.mock_identity_manager.register_queue.assert_called_once_with(
            self.mock_identity, self.object_types
        )

    def test_register_queue_fails(self):
        """Returns None when register_queue raises; a 5xx keeps its traceback."""
        self.mock_identity_manager.register_queue.side_effect = UnexpectedStatus(
            500, b"API Error", "https://test.com/api/"
        )
        with mock.patch.object(utils, "logger") as log:
            result = utils._setup_unified_stomp_connection(
                self.offering,
                self.mock_identity,
                self.mock_identity_manager,
                "test-agent",
                self.object_types,
            )
        self.assertIsNone(result)
        log.exception.assert_called_once()
        log.error.assert_not_called()

    def _refuse(self, status_code, detail, agent_user=None):
        """Register a queue Waldur refuses; return what was logged as an error."""
        self.mock_identity_manager.register_queue.side_effect = UnexpectedStatus(
            status_code,
            json.dumps({"detail": detail}).encode(),
            httpx.URL("https://waldur.example.com/api/"),
        )
        with mock.patch.object(utils, "logger") as log, mock.patch.object(
            utils, "_agent_user", return_value=agent_user
        ):
            result = utils._setup_unified_stomp_connection(
                self.offering,
                self.mock_identity,
                self.mock_identity_manager,
                "test-agent",
                self.object_types,
            )
        self.assertIsNone(result)
        # Explained in one line; nothing failed inside the agent, so no traceback.
        log.exception.assert_not_called()
        log.error.assert_called_once()
        fmt, message = log.error.call_args.args
        self.assertEqual(fmt, "%s")
        self.assertIsInstance(message, str)
        self.assertNotIn("\n", message)
        return message

    _CONFLICT = (
        "Queue is already registered by user staff (Staff User); ask them to "
        "deregister before taking over."
    )

    def test_queue_owned_by_another_user_is_explained(self):
        message = self._refuse(409, self._CONFLICT, agent_user="site-agent (Site Agent)")
        self.assertTrue(message.startswith("Event processing is off for offering test-offering"))
        self.assertIn("belongs to Waldur user staff (Staff User)", message)
        self.assertIn("this agent signs in as site-agent (Site Agent)", message)
        self.assertIn(
            "its orders are picked up only by order reconciliation, every "
            f"{utils.WALDUR_SITE_AGENT_RECONCILIATION_PERIOD_MINUTES} min, once "
            f"{utils.ORDER_RECONCILIATION_STUCK_MINUTES} min old",
            message,
        )
        self.assertIn("run the agent with that user's token", message)
        self.assertIn(f"delete agent identity {self.mock_identity.uuid.hex}", message)
        self.assertIn(f"retries every {utils.SETUP_RETRY_MAX_MINUTES} min", message)

    def test_queue_owner_explained_without_the_agent_user(self):
        message = self._refuse(409, self._CONFLICT)
        self.assertIn("this agent signs in as a different user", message)
        self.assertIn(f"delete agent identity {self.mock_identity.uuid.hex}", message)

    def test_reconciliation_left_out_without_order_processing(self):
        self.offering.order_processing_backend = ""
        message = self._refuse(409, self._CONFLICT, agent_user="site-agent")
        self.assertIn("so this agent receives none. To fix:", message)
        self.assertNotIn("reconciliation", message)

    def test_other_refusal_is_one_line(self):
        message = self._refuse(
            403, "You do not have permission to perform this action.", "u"
        )
        self.assertIn(
            "Waldur refused to register its event queue (HTTP 403: You do not have "
            "permission to perform this action.)",
            message,
        )
        self.assertIn("order reconciliation", message)
        self.assertIn("manages this offering's agent", message)
        self.assertNotIn("delete agent identity", message)

    def test_same_refusal_is_reported_once(self):
        self._refuse(409, self._CONFLICT, agent_user="site-agent")
        with mock.patch.object(utils, "logger") as log, mock.patch.object(
            utils, "_agent_user"
        ) as lookup:
            utils._setup_unified_stomp_connection(
                self.offering,
                self.mock_identity,
                self.mock_identity_manager,
                "test-agent",
                self.object_types,
            )
        log.error.assert_not_called()
        # The explanation is not built, so the agent's user is not looked up again.
        lookup.assert_not_called()

    def test_retriable_client_error_keeps_traceback(self):
        self.mock_identity_manager.register_queue.side_effect = UnexpectedStatus(
            429, b"slow down", httpx.URL("https://waldur.example.com/api/")
        )
        with mock.patch.object(utils, "logger") as log:
            result = utils._setup_unified_stomp_connection(
                self.offering,
                self.mock_identity,
                self.mock_identity_manager,
                "test-agent",
                self.object_types,
            )
        self.assertIsNone(result)
        log.exception.assert_called_once()

    @mock.patch("waldur_site_agent.event_processing.utils.EventSubscriptionManager")
    def test_connection_start_fails(self, mock_esm_class):
        """A registered queue whose broker is unreachable is still returned.

        The connection is handed to the listener and the event-mode watchdog to
        reconnect, so setup never blocks on a down broker and never registers twice.
        """
        self.mock_identity_manager.register_queue.return_value = self.unified_queue
        mock_esm = mock_esm_class.return_value
        mock_esm.setup_stomp_connection.return_value = mock.Mock()
        mock_esm.start_stomp_connection.return_value = False

        result = utils._setup_unified_stomp_connection(
            self.offering,
            self.mock_identity,
            self.mock_identity_manager,
            "test-agent",
            self.object_types,
        )
        self.assertIsNotNone(result)
        self.assertEqual(result[1], self.unified_queue)
        self.assertGreater(mock_esm.start_stomp_connection.call_args.kwargs["max_retries"], 0)

    def test_timeout_during_registration(self):
        """Returns None when register_queue times out."""
        self.mock_identity_manager.register_queue.side_effect = httpx.TimeoutException("Timeout")
        result = utils._setup_unified_stomp_connection(
            self.offering,
            self.mock_identity,
            self.mock_identity_manager,
            "test-agent",
            self.object_types,
        )
        self.assertIsNone(result)


class TestAgentUserLookup(unittest.TestCase):
    """_agent_user names the user the agent signs in as, or gives up quickly."""

    def _client(self, **get):
        client = mock.Mock()
        client.get_httpx_client.return_value.get = mock.Mock(**get)
        return client

    def _response(self, body):
        response = mock.Mock()
        response.json.return_value = body
        return response

    def test_username_and_full_name(self):
        client = self._client(
            return_value=self._response({"username": "agent", "full_name": "Site Agent"})
        )
        self.assertEqual(utils._agent_user(client), "agent (Site Agent)")
        get = client.get_httpx_client.return_value.get
        self.assertEqual(get.call_args.args, ("/api/users/me/",))
        self.assertEqual(
            get.call_args.kwargs["timeout"], utils._AGENT_USER_LOOKUP_TIMEOUT_SECONDS
        )

    def test_username_only(self):
        client = self._client(return_value=self._response({"username": "agent"}))
        self.assertEqual(utils._agent_user(client), "agent")

    def test_no_username(self):
        client = self._client(return_value=self._response({"full_name": "X"}))
        self.assertIsNone(utils._agent_user(client))

    def test_request_fails(self):
        client = self._client(side_effect=httpx.TimeoutException("slow"))
        self.assertIsNone(utils._agent_user(client))


class TestSetupStompSubscriptionsIntegration(unittest.TestCase):
    """Integration tests for setup_stomp_offering_subscriptions function."""

    def setUp(self) -> None:
        """Set up test fixtures."""
        self.offering = common_structures.Offering(
            name="test-offering",
            waldur_offering_uuid="test-offering-uuid",
            waldur_api_url="https://waldur.example.com/api/",
            waldur_api_token="test_token",
            backend_type="slurm",
            order_processing_backend="slurm",
            membership_sync_backend="slurm",
            stomp_ws_host="stomp.example.com",
            stomp_ws_port=443,
            stomp_ws_path="/rmqws-stomp",
        )

    @mock.patch("waldur_site_agent.event_processing.utils._setup_unified_stomp_connection")
    @mock.patch("waldur_site_agent.event_processing.utils._register_agent_identity")
    @mock.patch("waldur_site_agent.event_processing.utils._determine_observable_object_types")
    @mock.patch("waldur_site_agent.event_processing.utils.get_client_for_offering")
    def test_successful_setup_one_connection_for_all_types(
        self,
        mock_get_client,
        mock_determine_types,
        mock_register_identity,
        mock_setup_unified,
    ):
        """Unified: ONE connection regardless of how many object types are enabled."""
        mock_get_client.return_value = mock.Mock()
        mock_determine_types.return_value = [
            ObservableObjectTypeEnum.ORDER,
            ObservableObjectTypeEnum.USER_ROLE,
            ObservableObjectTypeEnum.RESOURCE,
        ]
        mock_identity = mock.Mock()
        mock_identity_manager = mock.Mock()
        mock_register_identity.return_value = (mock_identity, mock_identity_manager)

        mock_consumer = (mock.Mock(), mock.Mock(), self.offering)
        mock_setup_unified.return_value = mock_consumer

        result = utils.setup_stomp_offering_subscriptions(self.offering, "test-agent")

        # Exactly one consumer, from exactly one _setup_unified_stomp_connection call,
        # which received the FULL type list.
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0], mock_consumer)
        self.assertEqual(mock_setup_unified.call_count, 1)
        called_types = mock_setup_unified.call_args.args[4]
        self.assertEqual(len(called_types), 3)

    @mock.patch("waldur_site_agent.event_processing.utils._register_agent_identity")
    @mock.patch("waldur_site_agent.event_processing.utils._determine_observable_object_types")
    @mock.patch("waldur_site_agent.event_processing.utils.get_client_for_offering")
    def test_identity_registration_fails_returns_empty(
        self, mock_get_client, mock_determine_types, mock_register_identity
    ):
        """Test returns empty list when identity registration fails."""
        mock_get_client.return_value = mock.Mock()
        mock_determine_types.return_value = [ObservableObjectTypeEnum.ORDER]
        mock_register_identity.return_value = None  # Registration fails

        result = utils.setup_stomp_offering_subscriptions(self.offering, "test-agent")
        self.assertEqual(result, [])

    @mock.patch("waldur_site_agent.event_processing.utils._determine_observable_object_types")
    @mock.patch("waldur_site_agent.event_processing.utils.get_client_for_offering")
    def test_no_object_types_returns_empty(self, mock_get_client, mock_determine_types):
        """No enabled features -> no queue registered, empty result."""
        mock_get_client.return_value = mock.Mock()
        mock_determine_types.return_value = []  # No object types

        result = utils.setup_stomp_offering_subscriptions(self.offering, "test-agent")
        self.assertEqual(result, [])

    @mock.patch("waldur_site_agent.event_processing.utils._setup_unified_stomp_connection")
    @mock.patch("waldur_site_agent.event_processing.utils._register_agent_identity")
    @mock.patch("waldur_site_agent.event_processing.utils._determine_observable_object_types")
    @mock.patch("waldur_site_agent.event_processing.utils.get_client_for_offering")
    def test_connection_setup_fails_returns_empty(
        self,
        mock_get_client,
        mock_determine_types,
        mock_register_identity,
        mock_setup_unified,
    ):
        """Test returns empty list when the unified connection setup fails."""
        mock_get_client.return_value = mock.Mock()
        mock_determine_types.return_value = [
            ObservableObjectTypeEnum.ORDER,
            ObservableObjectTypeEnum.USER_ROLE,
        ]
        mock_register_identity.return_value = (mock.Mock(), mock.Mock())
        mock_setup_unified.return_value = None  # setup fails

        result = utils.setup_stomp_offering_subscriptions(self.offering, "test-agent")
        self.assertEqual(result, [])
        self.assertEqual(mock_setup_unified.call_count, 1)
