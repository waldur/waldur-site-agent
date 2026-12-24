"""Tests for periodic username/order/offering-user reconciliation and event processing main loop."""

import datetime
import unittest
from unittest import mock

from waldur_api_client.models.offering_user_state import OfferingUserState

from tests.fixtures import api_key_row, key_listing
from waldur_site_agent.common import structures as common_structures
from waldur_site_agent.event_processing import utils


def _make_offering(**overrides) -> common_structures.Offering:
    """Create a minimal Offering with sensible defaults for reconciliation tests."""
    defaults = dict(
        name="test-offering",
        waldur_offering_uuid="11111111-1111-1111-1111-111111111111",
        waldur_api_url="https://example.com/api/",
        waldur_api_token="token",
        backend_type="slurm",
    )
    defaults.update(overrides)
    return common_structures.Offering(**defaults)


class TestRunPeriodicUsernameReconciliation(unittest.TestCase):
    """Tests for run_periodic_username_reconciliation function."""

    def test_skips_offering_with_toggle_disabled(self):
        """Offerings without username_reconciliation_enabled are skipped entirely."""
        offering = _make_offering(
            username_reconciliation_enabled=False,
            stomp_enabled=True,
            membership_sync_backend="slurm",
        )
        with mock.patch(
            "waldur_site_agent.event_processing.utils.get_client_for_offering"
        ) as mock_get_client:
            utils.run_periodic_username_reconciliation([offering], "agent")
            mock_get_client.assert_not_called()

    def test_skips_offering_with_toggle_disabled_by_default(self):
        """Offerings without explicit toggle are skipped (default is False)."""
        offering = _make_offering(
            stomp_enabled=True,
            membership_sync_backend="waldur",
        )
        with mock.patch(
            "waldur_site_agent.event_processing.utils.get_client_for_offering"
        ) as mock_get_client:
            utils.run_periodic_username_reconciliation([offering], "agent")
            mock_get_client.assert_not_called()

    @mock.patch("waldur_site_agent.event_processing.utils.get_backend_for_offering")
    @mock.patch("waldur_site_agent.event_processing.utils.get_client_for_offering")
    def test_calls_sync_for_qualifying_offering(self, mock_get_client, mock_get_backend):
        """Reconciliation calls sync_offering_user_usernames for enabled offerings."""
        offering = _make_offering(
            username_reconciliation_enabled=True,
            membership_sync_backend="waldur",
        )
        mock_backend = mock.Mock()
        mock_backend.sync_offering_user_usernames.return_value = False
        mock_get_backend.return_value = (mock_backend, None)

        utils.run_periodic_username_reconciliation([offering], "agent")

        mock_get_client.assert_called_once()
        mock_get_backend.assert_called_once_with(offering, "membership_sync_backend")
        mock_backend.sync_offering_user_usernames.assert_called_once_with(
            offering.uuid, mock_get_client.return_value  # mock_get_client is now get_client_for_offering
        )

    @mock.patch("waldur_site_agent.event_processing.utils.get_backend_for_offering")
    @mock.patch("waldur_site_agent.event_processing.utils.get_client_for_offering")
    def test_logs_when_usernames_updated(self, mock_get_client, mock_get_backend):
        """When sync returns True, an info log is emitted."""
        offering = _make_offering(
            username_reconciliation_enabled=True,
            membership_sync_backend="waldur",
        )
        mock_backend = mock.Mock()
        mock_backend.sync_offering_user_usernames.return_value = True
        mock_get_backend.return_value = (mock_backend, None)

        with mock.patch("waldur_site_agent.event_processing.utils.logger") as mock_logger:
            utils.run_periodic_username_reconciliation([offering], "agent")
            mock_logger.info.assert_called_with(
                "Reconciliation: usernames updated for offering %s",
                offering.name,
            )

    @mock.patch("waldur_site_agent.event_processing.utils.get_backend_for_offering")
    @mock.patch("waldur_site_agent.event_processing.utils.get_client_for_offering")
    def test_exception_is_logged_and_does_not_propagate(self, mock_get_client, mock_get_backend):
        """Backend exceptions are logged and don't crash the loop."""
        offering = _make_offering(
            username_reconciliation_enabled=True,
            membership_sync_backend="waldur",
        )
        mock_backend = mock.Mock()
        mock_backend.sync_offering_user_usernames.side_effect = RuntimeError("backend down")
        mock_get_backend.return_value = (mock_backend, None)

        with mock.patch("waldur_site_agent.event_processing.utils.logger") as mock_logger:
            # Should not raise
            utils.run_periodic_username_reconciliation([offering], "agent")
            mock_logger.exception.assert_called_with(
                "Reconciliation failed for offering %s", offering.name
            )

    @mock.patch("waldur_site_agent.event_processing.utils.get_backend_for_offering")
    @mock.patch("waldur_site_agent.event_processing.utils.get_client_for_offering")
    def test_processes_multiple_offerings_independently(self, mock_get_client, mock_get_backend):
        """Each qualifying offering is processed even if one fails."""
        offering_a = _make_offering(
            name="offering-a",
            waldur_offering_uuid="aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
            username_reconciliation_enabled=True,
            membership_sync_backend="waldur",
        )
        offering_b = _make_offering(
            name="offering-b",
            waldur_offering_uuid="bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
            username_reconciliation_enabled=True,
            membership_sync_backend="waldur",
        )

        mock_backend_a = mock.Mock()
        mock_backend_a.sync_offering_user_usernames.side_effect = RuntimeError("fail")
        mock_backend_b = mock.Mock()
        mock_backend_b.sync_offering_user_usernames.return_value = False

        mock_get_backend.side_effect = [
            (mock_backend_a, None),
            (mock_backend_b, None),
        ]

        utils.run_periodic_username_reconciliation([offering_a, offering_b], "agent")

        # Both backends were called despite first one failing
        mock_backend_a.sync_offering_user_usernames.assert_called_once()
        mock_backend_b.sync_offering_user_usernames.assert_called_once()

    @mock.patch("waldur_site_agent.event_processing.utils.get_backend_for_offering")
    @mock.patch("waldur_site_agent.event_processing.utils.get_client_for_offering")
    def test_mixed_offerings_only_processes_qualifying(self, mock_get_client, mock_get_backend):
        """Only offerings with username_reconciliation_enabled are processed."""
        enabled = _make_offering(
            name="enabled",
            username_reconciliation_enabled=True,
            membership_sync_backend="waldur",
        )
        disabled_explicit = _make_offering(
            name="disabled-explicit",
            username_reconciliation_enabled=False,
            membership_sync_backend="waldur",
        )
        disabled_default = _make_offering(
            name="disabled-default",
            stomp_enabled=True,
            membership_sync_backend="waldur",
        )

        mock_backend = mock.Mock()
        mock_backend.sync_offering_user_usernames.return_value = False
        mock_get_backend.return_value = (mock_backend, None)

        utils.run_periodic_username_reconciliation(
            [enabled, disabled_explicit, disabled_default], "agent"
        )

        # Only the enabled offering triggers backend calls
        self.assertEqual(mock_get_backend.call_count, 1)
        mock_get_backend.assert_called_with(enabled, "membership_sync_backend")


class TestRunPeriodicOrderReconciliation(unittest.TestCase):
    """Tests for run_periodic_order_reconciliation function."""

    def test_skips_offering_without_order_processing_backend(self):
        """Offerings without order_processing_backend are skipped entirely."""
        offering = _make_offering(
            stomp_enabled=True,
        )
        with mock.patch(
            "waldur_site_agent.event_processing.utils.get_client_for_offering"
        ) as mock_get_client:
            utils.run_periodic_order_reconciliation([offering], "agent")
            mock_get_client.assert_not_called()

    def test_skips_polled_offering(self):
        """A polled offering's orders belong to order-process; replaying them here races it."""
        offering = _make_offering(order_processing_backend="slurm", stomp_enabled=False)
        with mock.patch(
            "waldur_site_agent.event_processing.utils.get_client_for_offering"
        ) as mock_get_client:
            utils.run_periodic_order_reconciliation([offering], "agent")
            mock_get_client.assert_not_called()

    @mock.patch(
        "waldur_site_agent.event_processing.utils.common_processors.OfferingOrderProcessor"
    )
    @mock.patch("waldur_site_agent.event_processing.utils.marketplace_orders_list")
    @mock.patch("waldur_site_agent.event_processing.utils.get_client_for_offering")
    def test_processes_stuck_orders(
        self, mock_get_client, mock_orders_list, mock_processor_cls
    ):
        """Reconciliation fetches stuck orders and processes each one."""
        offering = _make_offering(
            order_processing_backend="slurm",
            stomp_enabled=True,
        )
        stuck_order = mock.Mock()
        mock_orders_list.sync_all.return_value = [stuck_order]
        mock_processor = mock.Mock()
        mock_processor_cls.return_value = mock_processor

        utils.run_periodic_order_reconciliation([offering], "agent")

        mock_get_client.assert_called_once()
        # Verify modified_before cutoff is passed
        call_kwargs = mock_orders_list.sync_all.call_args.kwargs
        self.assertIn("modified_before", call_kwargs)
        # Processor processes each stuck order individually
        mock_processor.process_order_with_retries.assert_called_once_with(stuck_order)

    @mock.patch(
        "waldur_site_agent.event_processing.utils.common_processors.OfferingOrderProcessor"
    )
    @mock.patch("waldur_site_agent.event_processing.utils.marketplace_orders_list")
    @mock.patch("waldur_site_agent.event_processing.utils.get_client_for_offering")
    def test_skips_when_no_stuck_orders(
        self, mock_get_client, mock_orders_list, mock_processor_cls
    ):
        """No processing when there are no stuck orders."""
        offering = _make_offering(
            order_processing_backend="slurm",
            stomp_enabled=True,
        )
        mock_orders_list.sync_all.return_value = []

        utils.run_periodic_order_reconciliation([offering], "agent")

        mock_processor_cls.assert_not_called()

    @mock.patch(
        "waldur_site_agent.event_processing.utils.common_processors.OfferingOrderProcessor"
    )
    @mock.patch("waldur_site_agent.event_processing.utils.marketplace_orders_list")
    @mock.patch("waldur_site_agent.event_processing.utils.get_client_for_offering")
    def test_exception_is_logged_and_does_not_propagate(
        self, mock_get_client, mock_orders_list, mock_processor_cls
    ):
        """Backend exceptions are logged and don't crash the loop."""
        offering = _make_offering(
            order_processing_backend="slurm",
            stomp_enabled=True,
        )
        mock_orders_list.sync_all.side_effect = RuntimeError("backend down")

        with mock.patch(
            "waldur_site_agent.event_processing.utils.logger"
        ) as mock_logger:
            utils.run_periodic_order_reconciliation([offering], "agent")
            mock_logger.exception.assert_called_with(
                "Order reconciliation failed for offering %s", offering.name
            )

    @mock.patch(
        "waldur_site_agent.event_processing.utils.common_processors.OfferingOrderProcessor"
    )
    @mock.patch("waldur_site_agent.event_processing.utils.marketplace_orders_list")
    @mock.patch("waldur_site_agent.event_processing.utils.get_client_for_offering")
    def test_processes_multiple_offerings_independently(
        self, mock_get_client, mock_orders_list, mock_processor_cls
    ):
        """Each qualifying offering is processed even if one fails."""
        offering_a = _make_offering(
            name="offering-a",
            waldur_offering_uuid="aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
            order_processing_backend="slurm",
            stomp_enabled=True,
        )
        offering_b = _make_offering(
            name="offering-b",
            waldur_offering_uuid="bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
            order_processing_backend="slurm",
            stomp_enabled=True,
        )

        order_a = mock.Mock()
        order_b = mock.Mock()
        mock_orders_list.sync_all.side_effect = [[order_a], [order_b]]

        mock_proc_a = mock.Mock()
        mock_proc_a.process_order_with_retries.side_effect = RuntimeError("fail")
        mock_proc_b = mock.Mock()
        mock_processor_cls.side_effect = [mock_proc_a, mock_proc_b]

        utils.run_periodic_order_reconciliation([offering_a, offering_b], "agent")

        mock_proc_a.process_order_with_retries.assert_called_once_with(order_a)
        mock_proc_b.process_order_with_retries.assert_called_once_with(order_b)

    @mock.patch(
        "waldur_site_agent.event_processing.utils.common_processors.OfferingOrderProcessor"
    )
    @mock.patch("waldur_site_agent.event_processing.utils.marketplace_orders_list")
    @mock.patch("waldur_site_agent.event_processing.utils.get_client_for_offering")
    def test_mixed_offerings_only_processes_qualifying(
        self, mock_get_client, mock_orders_list, mock_processor_cls
    ):
        """Only offerings with order_processing_backend are processed."""
        with_backend = _make_offering(
            name="with-backend",
            order_processing_backend="slurm",
            stomp_enabled=True,
        )
        without_backend = _make_offering(
            name="without-backend",
        )

        stuck_order = mock.Mock()
        mock_orders_list.sync_all.return_value = [stuck_order]
        mock_processor = mock.Mock()
        mock_processor_cls.return_value = mock_processor

        utils.run_periodic_order_reconciliation(
            [with_backend, without_backend], "agent"
        )

        self.assertEqual(mock_processor_cls.call_count, 1)
        mock_processor.process_order_with_retries.assert_called_once_with(stuck_order)


class TestRunPeriodicOfferingUserReconciliation(unittest.TestCase):
    """Tests for run_periodic_offering_user_reconciliation function."""

    @mock.patch("waldur_site_agent.event_processing.utils.common_utils.update_offering_users")
    @mock.patch(
        "waldur_site_agent.event_processing.utils.marketplace_offering_users_list"
    )
    @mock.patch("waldur_site_agent.event_processing.utils.get_client_for_offering")
    def test_skips_username_retry_without_membership_sync_backend(
        self, mock_get_client, mock_ou_list, mock_update
    ):
        """No usernames to mint without a membership backend; the deletion sweep still runs."""
        offering = _make_offering(stomp_enabled=True)
        mock_ou_list.sync_all.return_value = []
        utils.run_periodic_offering_user_reconciliation([offering], "agent")
        mock_update.assert_not_called()
        # One list request, the sweep's departed-states listing: not the
        # stuck-user retry, and no profile-sync listing for a backend that does
        # not sync profiles.
        self.assertEqual(mock_ou_list.sync_all.call_count, 1)
        states = [c.kwargs.get("state") for c in mock_ou_list.sync_all.call_args_list]
        self.assertIn(OfferingUserState.REQUESTED_DELETION, states[0])
        mock_get_client.assert_called_once()

    @mock.patch("waldur_site_agent.event_processing.utils.common_utils.update_offering_users")
    @mock.patch(
        "waldur_site_agent.event_processing.utils.marketplace_offering_users_list"
    )
    @mock.patch("waldur_site_agent.event_processing.utils.get_client_for_offering")
    def test_fetches_stuck_users_and_calls_update(
        self, mock_get_client, mock_ou_list, mock_update
    ):
        """Reconciliation fetches stuck offering users and calls update_offering_users."""
        offering = _make_offering(membership_sync_backend="slurm")
        stuck_user = mock.Mock()
        # The stuck-user retry gets the stuck user; the sweep's listing gets nothing.
        mock_ou_list.sync_all.side_effect = [[stuck_user], []]
        mock_update.return_value = True

        utils.run_periodic_offering_user_reconciliation([offering], "agent")

        # The stuck-user retry, then the sweep's departed listing.
        self.assertEqual(mock_get_client.call_count, 2)
        self.assertEqual(mock_ou_list.sync_all.call_count, 2)
        call_kwargs = mock_ou_list.sync_all.call_args_list[0].kwargs
        self.assertEqual(
            set(call_kwargs["state"]),
            {
                OfferingUserState.REQUESTED,
                OfferingUserState.CREATING,
                OfferingUserState.ERROR_CREATING,
                OfferingUserState.PENDING_ACCOUNT_LINKING,
                OfferingUserState.PENDING_ADDITIONAL_VALIDATION,
            },
        )
        mock_update.assert_called_once_with(
            offering, mock_get_client.return_value, [stuck_user]
        )

    @mock.patch("waldur_site_agent.event_processing.utils.common_utils.update_offering_users")
    @mock.patch(
        "waldur_site_agent.event_processing.utils.marketplace_offering_users_list"
    )
    @mock.patch("waldur_site_agent.event_processing.utils.get_client_for_offering")
    def test_skips_when_no_stuck_users(
        self, mock_get_client, mock_ou_list, mock_update
    ):
        """No processing when there are no stuck offering users."""
        offering = _make_offering(membership_sync_backend="slurm")
        mock_ou_list.sync_all.return_value = []

        utils.run_periodic_offering_user_reconciliation([offering], "agent")

        mock_update.assert_not_called()

    @mock.patch("waldur_site_agent.event_processing.utils.common_utils.update_offering_users")
    @mock.patch(
        "waldur_site_agent.event_processing.utils.marketplace_offering_users_list"
    )
    @mock.patch("waldur_site_agent.event_processing.utils.get_client_for_offering")
    def test_exception_does_not_propagate(
        self, mock_get_client, mock_ou_list, mock_update
    ):
        """Exceptions are logged and don't crash the loop."""
        offering = _make_offering(membership_sync_backend="slurm")
        mock_ou_list.sync_all.side_effect = RuntimeError("backend down")

        with mock.patch(
            "waldur_site_agent.event_processing.utils.logger"
        ) as mock_logger:
            utils.run_periodic_offering_user_reconciliation([offering], "agent")
            mock_logger.exception.assert_any_call(
                "Offering user reconciliation failed for %s", offering.name
            )


class TestMainLoopTimers(unittest.TestCase):
    """Tests for the event processing main loop timer logic."""

    @mock.patch("waldur_site_agent.event_processing.main.time")
    @mock.patch("waldur_site_agent.event_processing.main.utils")
    @mock.patch("waldur_site_agent.event_processing.main.common_utils")
    def test_health_check_and_reconciliation_run_on_first_tick(
        self, mock_common_utils, mock_utils, mock_time
    ):
        """Both health check and reconciliation run immediately on first iteration."""
        from waldur_site_agent.event_processing import main

        config = mock.Mock(spec=common_structures.WaldurAgentConfiguration)
        config.waldur_offerings = [mock.Mock()]
        config.waldur_user_agent = "test-agent"
        config.expose_backend_error_details = True
        config.global_proxy = ""

        # time.time() must exceed both HEALTH_CHECK_INTERVAL (1800) and
        # RECONCILIATION_INTERVAL (3600) since last_* starts at 0.0
        mock_time.time.return_value = 5000.0
        mock_time.sleep.side_effect = BaseException("break loop")
        mock_utils.signal_handling.return_value.__enter__ = mock.Mock()
        mock_utils.signal_handling.return_value.__exit__ = mock.Mock(return_value=False)

        with self.assertRaises(BaseException):
            main.start(config)

        # All should have been called on the first tick (last_* starts at 0.0)
        mock_utils.send_agent_health_checks.assert_called()
        mock_utils.run_periodic_username_reconciliation.assert_called()
        mock_utils.run_periodic_order_reconciliation.assert_called()
        mock_utils.run_periodic_offering_user_reconciliation.assert_called()

    @mock.patch("waldur_site_agent.event_processing.main.time")
    @mock.patch("waldur_site_agent.event_processing.main.utils")
    @mock.patch("waldur_site_agent.event_processing.main.common_utils")
    def test_health_check_not_repeated_within_interval(
        self, mock_common_utils, mock_utils, mock_time
    ):
        """Health check does not repeat when interval hasn't elapsed."""
        from waldur_site_agent.event_processing import main

        config = mock.Mock(spec=common_structures.WaldurAgentConfiguration)
        config.waldur_offerings = [mock.Mock()]
        config.waldur_user_agent = "test-agent"
        config.expose_backend_error_details = True
        config.global_proxy = ""

        first_tick = 5000.0  # Exceeds both intervals, triggers on first tick
        second_tick = first_tick + 60  # 1 minute later — well within 30-min interval

        mock_time.time.side_effect = [first_tick, second_tick, second_tick]
        mock_time.sleep.side_effect = [None, BaseException("break loop")]
        mock_utils.signal_handling.return_value.__enter__ = mock.Mock()
        mock_utils.signal_handling.return_value.__exit__ = mock.Mock(return_value=False)

        with self.assertRaises(BaseException):
            main.start(config)

        # Health check: called once on first tick, not again on second
        self.assertEqual(mock_utils.send_agent_health_checks.call_count, 1)

    @mock.patch("waldur_site_agent.event_processing.main.time")
    @mock.patch("waldur_site_agent.event_processing.main.utils")
    @mock.patch("waldur_site_agent.event_processing.main.common_utils")
    def test_initial_processing_runs_before_loop(
        self, mock_common_utils, mock_utils, mock_time
    ):
        """run_initial_offering_processing is called before the main loop."""
        from waldur_site_agent.event_processing import main

        config = mock.Mock(spec=common_structures.WaldurAgentConfiguration)
        config.waldur_offerings = [mock.Mock()]
        config.waldur_user_agent = "test-agent"
        config.expose_backend_error_details = True
        config.global_proxy = ""

        # Make start_stomp_consumers raise to exit early
        mock_utils.run_initial_offering_processing.return_value = None
        mock_utils.start_stomp_consumers.side_effect = RuntimeError("stop")

        with self.assertRaises(SystemExit):
            main.start(config)

        mock_utils.run_initial_offering_processing.assert_called_once_with(
            config.waldur_offerings,
            config.waldur_user_agent,
            expose_backend_error_details=True,
        )

    @mock.patch("waldur_site_agent.event_processing.main.time")
    @mock.patch("waldur_site_agent.event_processing.main.utils")
    @mock.patch("waldur_site_agent.event_processing.main.common_utils")
    def test_exception_stops_consumers_and_exits(
        self, mock_common_utils, mock_utils, mock_time
    ):
        """Fatal exception in the loop stops STOMP consumers and calls sys.exit(1)."""
        from waldur_site_agent.event_processing import main

        config = mock.Mock(spec=common_structures.WaldurAgentConfiguration)
        config.waldur_offerings = [mock.Mock()]
        config.waldur_user_agent = "test-agent"
        config.expose_backend_error_details = True
        config.global_proxy = ""

        stomp_map = {"key": "value"}
        mock_utils.start_stomp_consumers.return_value = stomp_map
        mock_utils.signal_handling.return_value.__enter__ = mock.Mock()
        mock_utils.signal_handling.return_value.__exit__ = mock.Mock(return_value=False)

        # First time.time() call raises to simulate loop failure
        mock_time.time.side_effect = RuntimeError("unexpected")

        with self.assertRaises(SystemExit) as ctx:
            main.start(config)

        self.assertEqual(ctx.exception.code, 1)
        mock_utils.stop_stomp_consumers.assert_called_once_with(stomp_map)


UTILS = "waldur_site_agent.event_processing.utils"
KEYS = "waldur_site_agent.common.resource_api_keys"


def _key_backend(lifecycle=False):
    backend = mock.Mock()
    backend.supports_resource_api_keys = True
    backend.supports_resource_api_key_lifecycle = lifecycle
    return backend


def _stuck_row(
    state="Updating", pending_action="rotate", client_id="cid-1", backend_id="res-1", **extra
):
    """A key as the listing endpoint serves it."""
    return api_key_row(
        resource_backend_id=backend_id,
        client_id=client_id,
        state=state,
        pending_action=pending_action,
        **extra,
    )


def _acknowledged(mock_ack):
    return sorted(
        call.args[0].__name__.rsplit(".", 1)[-1].replace("marketplace_resource_api_keys_", "")
        for call in mock_ack.call_args_list
    )


@mock.patch(f"{UTILS}.get_client_for_offering")
@mock.patch(f"{UTILS}.get_backend_for_offering")
class TestRunPeriodicApiKeyReconciliation(unittest.TestCase):
    """Tests for run_periodic_api_key_reconciliation function."""

    def _sweep(self, mock_get_backend, backend, rows, **kwargs):
        offering = _make_offering(order_processing_backend="envoy", stomp_enabled=True)
        mock_get_backend.return_value = (backend, "1.0")
        listing = key_listing(rows)
        with mock.patch(f"{KEYS}.marketplace_resource_api_keys_list", listing), mock.patch(
            f"{KEYS}.utils.rotate_resource_api_key"
        ) as mock_rotate, mock.patch(f"{KEYS}._acknowledge") as mock_ack, mock.patch(
            f"{KEYS}._set_erred"
        ) as mock_erred, mock.patch(
            # Resume and update read the resource's pause first.
            f"{KEYS}._read_resource",
            return_value=mock.Mock(paused=False, downscaled=False),
        ):
            utils.run_periodic_api_key_reconciliation([offering], "agent", **kwargs)
        return listing, mock_rotate, mock_ack, mock_erred

    @staticmethod
    def _states(listing):
        return sorted(state.value for state in listing.sync_all.call_args.kwargs["state"])

    def test_skips_offering_without_order_processing_backend(
        self, mock_get_backend, mock_get_client
    ):
        """Key commands are an order-processing capability."""
        offering = _make_offering(stomp_enabled=True)
        utils.run_periodic_api_key_reconciliation([offering], "agent")
        mock_get_client.assert_not_called()

    def test_skips_polled_offering(self, mock_get_backend, mock_get_client):
        """A polled offering's key commands belong to order-process; replaying them races it."""
        offering = _make_offering(order_processing_backend="envoy", stomp_enabled=False)
        utils.run_periodic_api_key_reconciliation([offering], "agent")
        mock_get_backend.assert_not_called()
        mock_get_client.assert_not_called()

    def test_skips_backend_without_key_support(self, mock_get_backend, mock_get_client):
        """A backend that leaves supports_resource_api_keys False is not swept."""
        listing, *_ = self._sweep(mock_get_backend, mock.Mock(spec=[]), [])
        listing.sync_all.assert_not_called()

    def test_re_issues_the_rotation_of_a_stuck_key(self, mock_get_backend, mock_get_client):
        backend = _key_backend()
        stuck = _stuck_row()

        listing, mock_rotate, _, _ = self._sweep(mock_get_backend, backend, [stuck])

        filters = listing.sync_all.call_args.kwargs
        # Only long-stuck keys: a command still in flight must be left alone.
        self.assertIsInstance(filters["modified_before"], datetime.datetime)
        self.assertEqual(filters["offering_uuid"], "11111111-1111-1111-1111-111111111111")
        mock_rotate.assert_called_once_with(
            mock_get_client.return_value,
            str(stuck.uuid),
            "cid-1",
            backend,
            "res-1",
            str(stuck.resource_uuid),
            expose_backend_error_details=True,
            key_settings=None,
        )

    def test_a_backend_without_the_lifecycle_only_sweeps_updating_keys(
        self, mock_get_backend, mock_get_client
    ):
        listing, *_ = self._sweep(mock_get_backend, _key_backend(), [])
        self.assertEqual(self._states(listing), ["Updating"])

    def test_the_sweep_never_lists_deleted_keys(self, mock_get_backend, mock_get_client):
        """A deleted key is settled; replaying anything on it would resurrect it."""
        listing, *_ = self._sweep(mock_get_backend, _key_backend(lifecycle=True), [])
        self.assertEqual(self._states(listing), ["Creating", "Deleting", "Updating"])

    def test_replays_the_command_the_key_is_waiting_on(
        self, mock_get_backend, mock_get_client
    ):
        """A stuck pause is replayed as a pause, never as a rotation.

        A rotation over a lost pause would put a fresh secret on a key the portal
        asked to stop, and set_key would then be refused.
        """
        backend = _key_backend(lifecycle=True)
        rows = [
            _stuck_row(pending_action="pause", client_id="cid-p"),
            _stuck_row(pending_action="resume", client_id="cid-r"),
            _stuck_row(pending_action="update", client_id="cid-u"),
            _stuck_row(state="Deleting", pending_action="delete", client_id="cid-d"),
        ]

        _, mock_rotate, mock_ack, _ = self._sweep(mock_get_backend, backend, rows)

        mock_rotate.assert_not_called()
        backend.pause_resource_key.assert_called_once_with("cid-p", "res-1")
        backend.resume_resource_key.assert_called_once_with(
            "cid-r", "res-1", limits=None, allowed_models=None
        )
        backend.update_resource_key.assert_called_once_with(
            "cid-u", "res-1", limits=None, allowed_models=None
        )
        backend.delete_resource_key.assert_called_once_with("cid-d", "res-1")
        self.assertEqual(
            _acknowledged(mock_ack), ["set_deleted", "set_ok", "set_ok", "set_paused"]
        )

    def test_replays_a_stuck_request(self, mock_get_backend, mock_get_client):
        backend = _key_backend(lifecycle=True)
        backend.mint_resource_key.return_value = {"client_id": "res-1-3", "api_key": "sk-3"}
        row = _stuck_row(
            state="Creating", pending_action="create", client_id="", limits={"input_tokens": 5}
        )

        with mock.patch(f"{KEYS}.marketplace_resource_api_keys_set_key") as mock_set_key, mock.patch(
            f"{KEYS}.marketplace_provider_resources_retrieve"
        ):
            self._sweep(mock_get_backend, backend, [row])

        backend.mint_resource_key.assert_called_once_with(
            "res-1", [], limits={"input_tokens": 5}, allowed_models=None, resource_limits=None
        )
        self.assertEqual(mock_set_key.sync.call_args.kwargs["body"].client_id, "res-1-3")

    def test_replays_the_model_list_narrowed_by_the_resource(
        self, mock_get_backend, mock_get_client
    ):
        """The key keeps its own list; a command carries the one its resource's
        selection narrows it to, and so must a replay."""
        backend = _key_backend(lifecycle=True)
        rows = [
            _stuck_row(
                pending_action="update",
                client_id="cid-u",
                allowed_models=["*"],
                effective_models=["qwen"],
            ),
            # A Waldur that predates the effective list narrows nothing.
            _stuck_row(pending_action="resume", client_id="cid-r", allowed_models=["*"]),
        ]

        self._sweep(mock_get_backend, backend, rows)

        backend.update_resource_key.assert_called_once_with(
            "cid-u", "res-1", limits=None, allowed_models=["qwen"]
        )
        backend.resume_resource_key.assert_called_once_with(
            "cid-r", "res-1", limits=None, allowed_models=["*"]
        )

    def test_a_row_with_no_command_is_left_alone(self, mock_get_backend, mock_get_client):
        """Waldur names the command of every key in flight; without one there is
        nothing to replay, and guessing a rotation could resume a key it paused."""
        backend = _key_backend(lifecycle=True)
        _, mock_rotate, mock_ack, _ = self._sweep(
            mock_get_backend,
            backend,
            [_stuck_row(pending_action=""), _stuck_row(state="Deleting", pending_action="")],
        )
        mock_rotate.assert_not_called()
        mock_ack.assert_not_called()
        backend.delete_resource_key.assert_not_called()

    def test_the_sweep_forwards_the_error_exposure_flag(
        self, mock_get_backend, mock_get_client
    ):
        """An offering that opted out of raw backend errors opted out everywhere.

        The STOMP handler already honours the flag; the sweep acts on the same keys
        by another route, so leaving it on the default leaked exactly what the flag
        exists to withhold.
        """
        _, mock_rotate, _, _ = self._sweep(
            mock_get_backend,
            _key_backend(),
            [_stuck_row()],
            expose_backend_error_details=False,
        )
        self.assertIs(mock_rotate.call_args.kwargs["expose_backend_error_details"], False)

    def test_skips_when_nothing_is_stuck(self, mock_get_backend, mock_get_client):
        _, mock_rotate, mock_ack, _ = self._sweep(mock_get_backend, _key_backend(), [])
        mock_rotate.assert_not_called()
        mock_ack.assert_not_called()

    def test_one_failing_key_does_not_stop_the_others(
        self, mock_get_backend, mock_get_client
    ):
        """A sweep must not abandon the remaining keys when one command throws."""
        offering = _make_offering(order_processing_backend="envoy", stomp_enabled=True)
        mock_get_backend.return_value = (_key_backend(), "1.0")
        listing = key_listing([_stuck_row(client_id="cid-1"), _stuck_row(client_id="cid-2")])
        with mock.patch(f"{KEYS}.marketplace_resource_api_keys_list", listing), mock.patch(
            f"{KEYS}.utils.rotate_resource_api_key",
            side_effect=[Exception("gateway down"), None],
        ) as mock_rotate:
            utils.run_periodic_api_key_reconciliation([offering], "agent")

        self.assertEqual(mock_rotate.call_count, 2)

    def test_a_rotation_without_a_client_id_is_skipped(
        self, mock_get_backend, mock_get_client
    ):
        """No client_id means nothing to rotate from; it must not reach a URL."""
        _, mock_rotate, _, _ = self._sweep(
            mock_get_backend, _key_backend(), [_stuck_row(client_id="")]
        )
        mock_rotate.assert_not_called()

    def test_a_key_without_a_resource_backend_id_is_skipped(
        self, mock_get_backend, mock_get_client
    ):
        """An empty backend id makes envoy re-provision the key active on a paused
        resource: list_client_ids("") matches nothing, so the pause check sees no
        siblings and the fallback lands the key in the active Secret."""
        backend = _key_backend(lifecycle=True)
        _, mock_rotate, mock_ack, _ = self._sweep(
            mock_get_backend,
            backend,
            [
                _stuck_row(backend_id=""),
                _stuck_row(backend_id="", pending_action="resume"),
            ],
        )
        mock_rotate.assert_not_called()
        mock_ack.assert_not_called()
        backend.resume_resource_key.assert_not_called()

    def test_exception_is_logged_and_does_not_propagate(
        self, mock_get_backend, mock_get_client
    ):
        """One broken offering must not stop the tick loop."""
        offering = _make_offering(order_processing_backend="envoy", stomp_enabled=True)
        mock_get_backend.return_value = (_key_backend(), "1.0")
        listing = mock.Mock()
        listing.sync_all.side_effect = Exception("api down")
        with mock.patch(f"{KEYS}.marketplace_resource_api_keys_list", listing):
            utils.run_periodic_api_key_reconciliation([offering], "agent")
