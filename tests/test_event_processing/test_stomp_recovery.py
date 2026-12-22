"""Bounded STOMP setup and what the watchdog counts as unhealthy.

Every connect the agent makes outside a listener's own reconnect must be bounded:
an unbounded connect at startup or from the watchdog blocks the main loop (and
with it reconciliation and the heartbeat) for as long as the broker is down.
Only what a restart can fix may withhold the liveness heartbeat.
"""

import contextlib
import threading
import time
import unittest
import uuid
from unittest import mock

import httpx
from stomp.exception import ConnectFailedException
from waldur_api_client.errors import UnexpectedStatus

from waldur_site_agent.common import WALDUR_SITE_AGENT_STOMP_UNHEALTHY_AFTER_MINUTES
from waldur_site_agent.common import structures as common_structures
from waldur_site_agent.event_processing import event_subscription_manager as esm
from waldur_site_agent.event_processing import listener as listener_module
from waldur_site_agent.event_processing import utils as event_utils
from waldur_site_agent.event_processing import watchdog as watchdog_module
from waldur_site_agent.event_processing.event_subscription_manager import (
    WALDUR_LISTENER_NAME,
)
from waldur_site_agent.event_processing.listener import (
    BACKOFF_INITIAL,
    BACKOFF_JITTER,
    BACKOFF_MAX,
    RECONNECT_MAX_RETRIES,
    WaldurListener,
    connect_to_stomp_server,
)
from waldur_site_agent.event_processing.watchdog import StompWatchdog

TICK = 60.0
THRESHOLD = 300.0


def _offering(name="offering-1", offering_uuid="11111111111111111111111111111111"):
    return common_structures.Offering(
        name=name,
        waldur_offering_uuid=offering_uuid,
        waldur_api_url="https://waldur.example.com/api/",
        waldur_api_token="token",
        backend_type="slurm",
        order_processing_backend="slurm",
        membership_sync_backend="slurm",
        stomp_enabled=True,
        stomp_ws_host="localhost",
        stomp_ws_port=15674,
        stomp_ws_path="/ws",
    )


class _FakeConnection:
    """Stands in for WSStompConnection; ``connected`` is flipped by the fake connect."""

    def __init__(self, *args, **kwargs):
        self.kwargs = kwargs
        self.connected = False
        self.listeners = {}
        self.transport = mock.Mock()

    def is_connected(self):
        return self.connected

    def set_listener(self, name, listener):
        self.listeners[name] = listener

    def get_listener(self, name):
        return self.listeners.get(name)

    def set_ssl(self, *args, **kwargs):
        pass


class _Stack:
    """Patches REST registration and the STOMP layer below the agent's own code."""

    def __init__(self, broker_up=False):
        self.broker_up = broker_up
        self.connect_calls = []
        self.connections = []
        self.manager = mock.Mock()
        self.manager.register_identity.return_value = mock.Mock(uuid=uuid.uuid4())
        self.manager.register_queue.side_effect = self._register_queue

    def _register_queue(self, identity, object_types):
        return common_structures.UnifiedQueue(
            queue_name="consumer_q", rmq_username="rmq-user", vhost="vhost"
        )

    def connect(self, connection, username, password, max_retries=0, **kwargs):
        self.connect_calls.append({"max_retries": max_retries, **kwargs})
        if not self.broker_up:
            raise ConnectFailedException("broker down")
        connection.connected = True

    def make_connection(self, *args, **kwargs):
        connection = _FakeConnection(*args, **kwargs)
        self.connections.append(connection)
        return connection

    @contextlib.contextmanager
    def active(self):
        rest = mock.Mock(_verify_ssl=False)
        with contextlib.ExitStack() as stack:
            stack.enter_context(
                mock.patch.object(event_utils, "get_client_for_offering", return_value=rest)
            )
            stack.enter_context(
                mock.patch.object(esm.utils, "get_client_for_offering", return_value=rest)
            )
            stack.enter_context(
                mock.patch.object(
                    event_utils.agent_identity_management,
                    "AgentIdentityManager",
                    return_value=self.manager,
                )
            )
            stack.enter_context(
                mock.patch.object(esm.stomp, "WSStompConnection", side_effect=self.make_connection)
            )
            stack.enter_context(
                mock.patch.object(esm, "connect_to_stomp_server", side_effect=self.connect)
            )
            stack.enter_context(
                mock.patch.object(
                    listener_module, "connect_to_stomp_server", side_effect=self.connect
                )
            )
            stack.enter_context(
                mock.patch.object(
                    event_utils,
                    "offering_expects_target_consumers",
                    return_value=False,
                    create=True,
                )
            )
            yield self


def _watchdog(consumers_map, offerings):
    return StompWatchdog(consumers_map, offerings, "test-agent", unhealthy_after=THRESHOLD)


# ---------------------------------------------------------------------------
# 1. The watchdog's setup retry must not block on a down broker
# ---------------------------------------------------------------------------


class TestWatchdogSetupIsBounded(unittest.TestCase):
    def test_setup_retry_connects_once_and_keeps_the_consumer(self):
        offering = _offering()
        consumers_map = {}
        with _Stack(broker_up=False).active() as stack:
            watchdog = _watchdog(consumers_map, [offering])
            watchdog.check(1000.0)

            self.assertTrue(stack.connect_calls)
            self.assertTrue(all(c["max_retries"] == 1 for c in stack.connect_calls))
            # Registered even though the broker refused: later ticks only reconnect.
            self.assertIn((offering.name, offering.uuid), consumers_map)

            watchdog.check(1000.0 + TICK)
            watchdog.check(1000.0 + 2 * TICK)

        stack.manager.register_queue.assert_called_once()
        self.assertGreaterEqual(len(stack.connect_calls), 3)

    def test_recovered_broker_is_picked_up_by_reconnect(self):
        offering = _offering()
        consumers_map = {}
        stack = _Stack(broker_up=False)
        with stack.active():
            watchdog = _watchdog(consumers_map, [offering])
            watchdog.check(1000.0)
            stack.broker_up = True
            watchdog.check(1000.0 + TICK)

        connection = consumers_map[(offering.name, offering.uuid)][0][0]
        self.assertTrue(connection.is_connected())


# ---------------------------------------------------------------------------
# 2. Startup is bounded; only restart-fixable failures withhold liveness
# ---------------------------------------------------------------------------


class TestStartupIsBounded(unittest.TestCase):
    def test_startup_connect_is_bounded_and_consumer_kept(self):
        offering = _offering()
        with _Stack(broker_up=False).active() as stack:
            consumers_map = event_utils.start_stomp_consumers([offering], "test-agent")

        self.assertTrue(stack.connect_calls)
        for call in stack.connect_calls:
            self.assertGreater(call["max_retries"], 0)
        self.assertIn((offering.name, offering.uuid), consumers_map)


class TestStartupConnectHoldsTheReconnectLock(unittest.TestCase):
    def test_connection_closed_during_startup_is_not_reconnected_twice(self):
        offering = _offering()
        connection = mock.Mock()
        listener = WaldurListener(
            connection, "q", "rmq-user", "p", mock.Mock(), offering, "ua"
        )
        connection.get_listener.return_value = listener
        calls = []

        def connect(*_args, **_kwargs):
            calls.append(listener.reconnect_in_progress())
            listener.on_disconnected()  # the broker closed the startup attempt
            raise ConnectFailedException("Connection closed before it could be used")

        manager = esm.EventSubscriptionManager.__new__(esm.EventSubscriptionManager)
        manager.offering = offering
        with mock.patch.object(listener_module, "connect_to_stomp_server", side_effect=connect):
            started = manager.start_stomp_connection(
                mock.Mock(queue_name="q", rmq_username="rmq-user"), connection, max_retries=3
            )

        self.assertFalse(started)
        # One loop only, holding the lock: on_disconnected did not start another.
        self.assertEqual(calls, [True])


class TestOnlyRestartFixableFailuresWithholdLiveness(unittest.TestCase):
    def _failing_registration(self, status_code):
        return UnexpectedStatus(status_code, b"refused", httpx.URL("https://waldur/api/"))

    def test_persistent_registration_refusal_keeps_liveness(self):
        offering = _offering()
        stack = _Stack(broker_up=True)
        stack.manager.register_queue.side_effect = self._failing_registration(409)
        event_utils._reported_queue_refusals.clear()
        self.addCleanup(event_utils._reported_queue_refusals.clear)
        # A refused queue is explained by event_processing.utils, not the watchdog.
        with stack.active(), mock.patch.object(event_utils, "logger") as log, mock.patch.object(
            event_utils, "_agent_user", return_value=None
        ):
            watchdog = _watchdog({}, [offering])
            results = [watchdog.check(1000.0 + TICK * i) for i in range(30)]

        self.assertTrue(all(results))
        log.error.assert_called_once()

    def test_queue_owned_by_another_user_is_explained_once(self):
        offering = _offering()
        stack = _Stack(broker_up=True)
        stack.manager.register_queue.side_effect = UnexpectedStatus(
            409,
            b'{"detail": "Queue is already registered by user staff (Staff User); '
            b'ask them to deregister before taking over."}',
            httpx.URL("https://waldur/api/"),
        )
        event_utils._reported_queue_refusals.clear()
        self.addCleanup(event_utils._reported_queue_refusals.clear)
        with stack.active(), mock.patch.object(
            watchdog_module, "logger"
        ) as watchdog_log, mock.patch.object(event_utils, "logger") as log, mock.patch.object(
            event_utils, "_agent_user", return_value="site-agent"
        ) as lookup:
            consumers_map = event_utils.start_stomp_consumers([offering], "test-agent")
            watchdog = _watchdog(consumers_map, [offering])
            results = [watchdog.check(1000.0 + TICK * i) for i in range(60)]

        self.assertTrue(all(results))
        # Startup and every watchdog retry are refused: one line, one user lookup.
        self.assertGreater(stack.manager.register_queue.call_count, 2)
        log.error.assert_called_once()
        lookup.assert_called_once()
        watchdog_log.error.assert_not_called()
        fmt, message = log.error.call_args.args
        self.assertEqual(fmt, "%s")
        identity = stack.manager.register_identity.return_value
        self.assertIn("this agent signs in as site-agent", message)
        self.assertIn(f"delete agent identity {identity.uuid.hex}", message)

    def test_transient_registration_failure_withholds_liveness(self):
        offering = _offering()
        stack = _Stack(broker_up=True)
        stack.manager.register_queue.side_effect = self._failing_registration(503)
        with stack.active():
            watchdog = _watchdog({}, [offering])
            results = [watchdog.check(1000.0 + TICK * i) for i in range(30)]

        self.assertTrue(results[0])
        self.assertFalse(results[-1])

    def test_down_federation_target_keeps_liveness(self):
        offering = _offering()
        target_offering = _offering("Target: offering-1", "22222222222222222222222222222222")
        main = _FakeConnection()
        main.connected = True
        target = _FakeConnection()
        target.set_listener(
            WALDUR_LISTENER_NAME,
            WaldurListener(target, "q", "u", "p", mock.Mock(), target_offering, "ua"),
        )
        queue = mock.Mock(queue_name="q")
        consumers_map = {
            (offering.name, offering.uuid): [
                (main, queue, offering),
                (target, queue, target_offering),
            ]
        }
        with _Stack(broker_up=False).active(), mock.patch.object(
            watchdog_module, "logger"
        ) as log:
            watchdog = _watchdog(consumers_map, [offering])
            results = [watchdog.check(1000.0 + TICK * i) for i in range(30)]

        self.assertTrue(all(results))
        self.assertTrue(log.error.called)


class TestIdentityRefusedDuringUpgrade(unittest.TestCase):
    """A Waldur mid-upgrade refuses the agent identity; the agent recovers once it stops.

    Seen on a rolling mastermind upgrade that renamed the offering type: pods still
    on the old build answered identity registration with a 400 for every offering.
    An agent that gives up there runs without consumers until restarted (#92).
    """

    def _refusal(self):
        return UnexpectedStatus(
            400,
            b'{"offering":["Offering type Marketplace.SiteAgent is not supported '
            b'by site agents."]}',
            httpx.URL("https://waldur/api/"),
        )

    def test_consumer_is_set_up_once_the_refusal_clears(self):
        offering = _offering()
        key = (offering.name, offering.uuid)
        stack = _Stack(broker_up=True)
        stack.manager.register_identity.side_effect = self._refusal()

        with stack.active(), mock.patch.object(watchdog_module, "logger") as log:
            consumers_map = event_utils.start_stomp_consumers([offering], "test-agent")
            self.assertNotIn(key, consumers_map)

            watchdog = _watchdog(consumers_map, [offering])
            now = 1000.0
            results = []
            for _ in range(30):
                results.append(watchdog.check(now))
                now += TICK

            # A refusal is not something a restart fixes: liveness stays up and
            # the refusal is reported once, not on every retry.
            self.assertTrue(all(results))
            log.error.assert_called_once()
            stack.manager.register_queue.assert_not_called()

            # The upgrade finishes: the next retry, no later than SETUP_RETRY_MAX
            # after the last attempt, sets the consumer up.
            stack.manager.register_identity.side_effect = None
            deadline = now + watchdog_module.SETUP_RETRY_MAX
            while key not in consumers_map and now <= deadline:
                self.assertTrue(watchdog.check(now))
                now += TICK

        self.assertIn(key, consumers_map)
        stack.manager.register_queue.assert_called_once()
        connection = consumers_map[key][0][0]
        self.assertTrue(connection.is_connected())


# ---------------------------------------------------------------------------
# 3. A flapping connection is not "recovered"; a lost queue is re-registered
# ---------------------------------------------------------------------------


class TestFlappingConnection(unittest.TestCase):
    def test_connection_that_drops_between_ticks_stays_down(self):
        offering = _offering()
        connection = _FakeConnection()
        connection.set_listener(
            WALDUR_LISTENER_NAME,
            WaldurListener(connection, "q", "u", "p", mock.Mock(), offering, "ua"),
        )
        consumers_map = {
            (offering.name, offering.uuid): [(connection, mock.Mock(queue_name="q"), offering)]
        }
        with _Stack(broker_up=True).active():
            watchdog = _watchdog(consumers_map, [offering])
            results = []
            for i in range(30):
                # The server closes right after CONNECTED (SUBSCRIBE NOT_FOUND).
                connection.connected = False
                results.append(watchdog.check(1000.0 + TICK * i))

        self.assertFalse(results[-1])


class TestQueueNotFound(unittest.TestCase):
    def test_not_found_error_reregisters_the_queue(self):
        reregistered = threading.Event()
        listener = WaldurListener(
            mock.Mock(),
            "consumer_q",
            "u",
            "p",
            mock.Mock(),
            mock.Mock(),
            "ua",
            on_queue_missing=reregistered.set,
        )
        frame = mock.Mock(
            headers={"message": "NOT_FOUND - no queue 'consumer_q' in vhost 'v'"}, body=""
        )

        listener.on_error(frame)

        self.assertTrue(reregistered.wait(timeout=2))

    def test_rabbitmq_stomp_not_found_reregisters_the_queue(self):
        # What RabbitMQ 4.x's STOMP plugin actually sends: lowercase ``not_found``.
        reregistered = threading.Event()
        listener = WaldurListener(
            mock.Mock(), "q", "u", "p", mock.Mock(), mock.Mock(), "ua",
            on_queue_missing=reregistered.set,
        )

        listener.on_error(
            mock.Mock(headers={"message": "not_found"}, body="no queue 'q' in vhost '/'")
        )

        self.assertTrue(reregistered.wait(timeout=2))

    def test_other_errors_do_not_reregister(self):
        callback = mock.Mock()
        listener = WaldurListener(
            mock.Mock(), "q", "u", "p", mock.Mock(), mock.Mock(), "ua", on_queue_missing=callback
        )

        listener.on_error(
            mock.Mock(headers={"message": "Duplicated subscription identifier"}, body="")
        )

        callback.assert_not_called()

    def _listener(self, on_queue_missing, username="u"):
        return WaldurListener(
            mock.Mock(), "q", username, "p", mock.Mock(), mock.Mock(), "ua",
            on_queue_missing=on_queue_missing,
        )

    def test_queue_on_a_stopped_node_is_not_registered_again(self):
        # The queue exists; its node is down. Registering it cannot bring the node
        # back, and a registration that fails half-way in Waldur can delete the
        # agent's RabbitMQ user. Texts as sent by RabbitMQ 4.4 and 3.13.
        callback = mock.Mock()
        listener = self._listener(callback)
        for frame in (
            mock.Mock(
                headers={"message": "not_found"},
                body="queue 'q' in vhost '/' process is stopped by supervisor",
            ),
            mock.Mock(
                headers={"message": "not_found"},
                body="NOT_FOUND - queue 'q' in vhost '/' process is stopped by supervisor",
            ),
            mock.Mock(
                headers={"message": "not_found"},
                body="NOT_FOUND - home node 'rabbit@b' of durable queue 'q' in vhost '/' "
                "is down or inaccessible",
            ),
        ):
            listener.on_error(frame)

        time.sleep(0.1)
        callback.assert_not_called()

    def test_refused_login_registers_the_queue_again(self):
        # Waldur may have replaced the queue's RabbitMQ user; registering returns it.
        reregistered = threading.Event()
        listener = self._listener(reregistered.set)

        listener.on_error(
            mock.Mock(
                headers={"message": "Bad CONNECT"},
                body="Access refused for user 'u'",
            )
        )

        self.assertTrue(reregistered.wait(timeout=2))

    def test_new_rabbitmq_user_is_used_from_then_on(self):
        listener = self._listener(
            lambda: mock.Mock(rmq_username="new-user"), username="old-user"
        )

        with mock.patch.object(listener_module, "logger") as logger:
            listener._reregister_queue()

        self.assertEqual(listener.username, "new-user")
        self.assertIn("new RabbitMQ user", logger.warning.call_args.args[0])

    @mock.patch.object(listener_module.time, "sleep")
    def test_retries_log_in_as_a_user_replaced_meanwhile(self, _sleep):
        # The refused login starts the registration while the reconnect is already
        # retrying: its next attempt must use the new user, not the one it began with.
        connection = mock.Mock()
        logins = []
        connection.is_connected.side_effect = lambda: len(logins) == 2

        def connect(user, password, **_kwargs):
            logins.append(user)
            if len(logins) == 1:
                listener._reregister_queue()  # what on_error starts on Bad CONNECT
                raise ConnectFailedException("Broker rejected the STOMP CONNECT")

        connection.connect.side_effect = connect
        listener = WaldurListener(
            connection, "q", "old-user", "p", mock.Mock(), mock.Mock(), "ua",
            on_queue_missing=lambda: mock.Mock(rmq_username="new-user"),
        )

        self.assertTrue(listener.reconnect(max_retries=3))

        self.assertEqual(logins, ["old-user", "new-user"])

    def test_registration_without_a_user_keeps_the_current_one(self):
        for result in (None, mock.Mock(rmq_username=None), mock.Mock(rmq_username="u")):
            listener = self._listener(lambda result=result: result)

            listener._reregister_queue()

            self.assertEqual(listener.username, "u")

    def test_failed_registration_keeps_the_current_user(self):
        listener = self._listener(mock.Mock(side_effect=RuntimeError("502")))

        with mock.patch.object(listener_module, "logger") as logger:
            listener._reregister_queue()

        logger.exception.assert_called_once()
        self.assertEqual(listener.username, "u")


# The ERROR frame RabbitMQ's STOMP plugin sends when the broker cancels a consumer
# (queue deleted, or its home node went down); the connection itself stays open.
_SERVER_CANCEL_FRAME = mock.Mock(
    headers={"message": "Server cancelled subscription", "subscription": "consumer_q"},
    body=(
        "The server has canceled a subscription.\n"
        "No more messages will be delivered for \"id='consumer_q'\".\n"
    ),
)


class TestServerCancelledSubscription(unittest.TestCase):
    def _listener(self, connection=None, on_queue_missing=None):
        return WaldurListener(
            connection or mock.Mock(),
            "consumer_q",
            "u",
            "p",
            mock.Mock(),
            mock.Mock(),
            "ua",
            on_queue_missing=on_queue_missing,
        )

    @staticmethod
    def _receipt_of(connection):
        return connection.subscribe.call_args.kwargs["headers"]["receipt"]

    def test_cancel_subscribes_again_on_the_same_connection(self):
        connection = mock.Mock()
        listener = self._listener(connection)

        listener.on_error(_SERVER_CANCEL_FRAME)

        connection.subscribe.assert_called_once()
        kwargs = connection.subscribe.call_args.kwargs
        self.assertEqual(kwargs["destination"], "/amq/queue/consumer_q")
        self.assertEqual(kwargs["id"], "consumer_q")
        self.assertTrue(kwargs["headers"]["receipt"])
        self.assertTrue(listener.subscription_cancelled())

    def test_cancel_does_not_close_the_socket_from_another_thread(self):
        # disconnect_socket() off the receiver thread runs the reconnect there and
        # can leave stomp.py's notified_on_disconnect set, hiding the next drop.
        connection = mock.Mock()
        listener = self._listener(connection)

        listener.on_error(_SERVER_CANCEL_FRAME)

        connection.transport.disconnect_socket.assert_not_called()
        connection.disconnect.assert_not_called()

    def test_receipt_of_the_resubscribe_clears_the_cancel(self):
        connection = mock.Mock()
        listener = self._listener(connection)
        listener.on_error(_SERVER_CANCEL_FRAME)

        listener.on_receipt(mock.Mock(headers={"receipt-id": "something-else"}))
        self.assertTrue(listener.subscription_cancelled())

        listener.on_receipt(mock.Mock(headers={"receipt-id": self._receipt_of(connection)}))
        self.assertFalse(listener.subscription_cancelled())

    def test_unconfirmed_resubscribe_is_not_repeated_too_soon(self):
        connection = mock.Mock()
        listener = self._listener(connection)
        clock = {"now": 100.0}
        with mock.patch.object(listener_module.time, "monotonic", lambda: clock["now"]):
            listener.on_error(_SERVER_CANCEL_FRAME)
            listener.resubscribe()
            self.assertEqual(connection.subscribe.call_count, 1)

            clock["now"] += listener_module.RESUBSCRIBE_RECEIPT_TIMEOUT + 1
            listener.resubscribe()

        self.assertEqual(connection.subscribe.call_count, 2)

    def test_resubscribe_does_nothing_while_subscribed(self):
        connection = mock.Mock()
        listener = self._listener(connection)

        listener.resubscribe()

        connection.subscribe.assert_not_called()

    def test_a_failing_resubscribe_is_logged_not_raised(self):
        connection = mock.Mock()
        connection.subscribe.side_effect = OSError("socket gone")
        listener = self._listener(connection)

        listener.on_error(_SERVER_CANCEL_FRAME)

        self.assertTrue(listener.subscription_cancelled())

    def test_cancel_does_not_reregister_the_queue(self):
        # Re-registration is left to the not_found the resubscribe gets if the
        # queue really is gone; a node restart needs no new registration.
        callback = mock.Mock()
        listener = self._listener(on_queue_missing=callback)

        listener.on_error(_SERVER_CANCEL_FRAME)

        callback.assert_not_called()

    def test_messages_of_the_cancelled_subscription_are_not_acked(self):
        connection = mock.Mock()
        listener = self._listener(connection)
        generation = listener._connection_generation

        listener.on_error(_SERVER_CANCEL_FRAME)
        listener._ack(generation, mock.Mock(headers={"ack": "a-1"}))

        connection.ack.assert_not_called()

    def test_connected_subscribes_again_and_clears_the_cancel(self):
        connection = mock.Mock()
        listener = self._listener(connection)
        listener.on_error(_SERVER_CANCEL_FRAME)
        connection.subscribe.reset_mock()

        listener.on_connected(mock.Mock())

        connection.subscribe.assert_called_once()
        self.assertNotIn("receipt", connection.subscribe.call_args.kwargs["headers"])
        self.assertFalse(listener.subscription_cancelled())

    def test_other_errors_do_not_subscribe_again(self):
        connection = mock.Mock()
        listener = self._listener(connection)

        listener.on_error(mock.Mock(headers={"message": "ACCESS_REFUSED"}, body=""))

        connection.subscribe.assert_not_called()
        self.assertFalse(listener.subscription_cancelled())


class TestWatchdogCancelledSubscription(unittest.TestCase):
    def _setup(self):
        offering = _offering()
        connection = _FakeConnection()
        connection.connected = True
        connection.subscribe = mock.Mock()
        listener = WaldurListener(connection, "consumer_q", "u", "p", mock.Mock(), offering, "ua")
        connection.set_listener(WALDUR_LISTENER_NAME, listener)
        consumers_map = {
            (offering.name, offering.uuid): [
                (connection, mock.Mock(queue_name="consumer_q"), offering)
            ]
        }
        return offering, connection, listener, consumers_map

    def test_unconfirmed_resubscribe_is_sent_again_and_fails_liveness(self):
        offering, connection, listener, consumers_map = self._setup()
        # The cancel happened and the SUBSCRIBE sent then was never confirmed.
        listener._subscription_cancelled.set()
        with mock.patch.object(listener, "resubscribe") as resubscribe, _Stack().active():
            watchdog = _watchdog(consumers_map, [offering])
            results = [watchdog.check(1000.0 + TICK * i) for i in range(10)]

        resubscribe.assert_called()
        connection.transport.disconnect_socket.assert_not_called()
        self.assertTrue(results[0])
        self.assertFalse(results[-1])

    def test_watchdog_resubscribe_sends_a_frame_and_returns(self):
        offering, connection, listener, consumers_map = self._setup()
        listener._subscription_cancelled.set()
        with _Stack().active():
            _watchdog(consumers_map, [offering]).check(1000.0)

        connection.subscribe.assert_called_once()
        connection.transport.disconnect_socket.assert_not_called()

    def test_consumer_recovers_once_the_resubscribe_is_confirmed(self):
        offering, connection, listener, consumers_map = self._setup()
        listener._subscription_cancelled.set()
        with _Stack().active():
            watchdog = _watchdog(consumers_map, [offering])
            for i in range(10):
                watchdog.check(1000.0 + TICK * i)
            receipt = connection.subscribe.call_args.kwargs["headers"]["receipt"]
            listener.on_receipt(mock.Mock(headers={"receipt-id": receipt}))
            results = [watchdog.check(1000.0 + TICK * i) for i in range(10, 13)]

        self.assertTrue(results[-1])

    def test_cancelled_consumer_is_left_to_a_reconnect_in_progress(self):
        offering, connection, listener, consumers_map = self._setup()
        listener._subscription_cancelled.set()
        listener._reconnect_lock.acquire()
        try:
            with mock.patch.object(listener, "resubscribe") as resubscribe, _Stack().active():
                _watchdog(consumers_map, [offering]).check(1000.0)
        finally:
            listener._reconnect_lock.release()

        resubscribe.assert_not_called()


# ---------------------------------------------------------------------------
# 4. Each expected consumer is retried on its own
# ---------------------------------------------------------------------------


class TestPartialSetup(unittest.TestCase):
    def test_missing_target_is_retried_while_main_is_present(self):
        offering = _offering()
        main = _FakeConnection()
        main.connected = True
        target = (_FakeConnection(), mock.Mock(queue_name="t"), _offering("T", "2" * 32))
        consumers_map = {(offering.name, offering.uuid): [(main, mock.Mock(), offering)]}
        with _Stack().active(), mock.patch.object(
            event_utils, "offering_expects_target_consumers", return_value=True
        ), mock.patch.object(
            event_utils, "setup_offering_target_consumers", return_value=[target]
        ) as setup_targets:
            _watchdog(consumers_map, [offering]).check(1000.0)

        setup_targets.assert_called_once()
        self.assertIn(target, consumers_map[(offering.name, offering.uuid)])

    def test_missing_main_is_retried_while_target_is_present(self):
        offering = _offering()
        target_offering = _offering("Target", "2" * 32)
        target = _FakeConnection()
        target.connected = True
        consumers_map = {
            (offering.name, offering.uuid): [(target, mock.Mock(), target_offering)]
        }
        with _Stack(broker_up=True).active() as stack:
            _watchdog(consumers_map, [offering]).check(1000.0)

        stack.manager.register_queue.assert_called_once()
        offerings_in_map = [c[2] for c in consumers_map[(offering.name, offering.uuid)]]
        self.assertIn(offering, offerings_in_map)


# ---------------------------------------------------------------------------
# 5. Connects are bounded in time, not only in attempts
# ---------------------------------------------------------------------------


class TestConnectTimeout(unittest.TestCase):
    def test_connect_without_connected_frame_times_out(self):
        connection = mock.Mock()
        connection.is_connected.return_value = False
        connection.transport.connection_error = False
        clock = {"now": 0.0}

        def fake_sleep(seconds):
            clock["now"] += seconds

        with mock.patch.object(listener_module.time, "monotonic", lambda: clock["now"]), \
                mock.patch.object(listener_module.time, "sleep", side_effect=fake_sleep):
            with self.assertRaises(ConnectFailedException):
                connect_to_stomp_server(
                    connection, "u", "p", max_retries=1, connect_timeout=5.0
                )

        self.assertLess(clock["now"], 60.0)

    def test_connection_closed_after_connected_fails_fast(self):
        # SUBSCRIBE not_found: the broker closes the connection a few ms after
        # CONNECTED, between two polls. Waiting the full timeout would stall every
        # retry; closing the socket from here would run stomp.py's disconnect
        # notification off the receiver thread.
        connection = mock.Mock()
        connection.is_connected.return_value = False
        connection.transport.connection_error = False
        connection.transport.running = False
        clock = {"now": 0.0}

        def fake_sleep(seconds):
            clock["now"] += seconds

        with mock.patch.object(listener_module.time, "monotonic", lambda: clock["now"]), \
                mock.patch.object(listener_module.time, "sleep", side_effect=fake_sleep):
            with self.assertRaises(ConnectFailedException):
                listener_module._wait_until_connected(connection, 30.0)

        self.assertEqual(clock["now"], 0.0)
        connection.transport.disconnect_socket.assert_not_called()

    @mock.patch.object(esm.stomp, "WSStompConnection")
    def test_websocket_connect_has_a_socket_timeout(self, ws_connection):
        ws_connection.return_value.transport = mock.Mock()
        manager = esm.EventSubscriptionManager(_offering())
        queue = common_structures.UnifiedQueue(queue_name="q", rmq_username="u", vhost="v")

        manager.setup_stomp_connection(queue, "localhost", 15674, "/ws")

        self.assertTrue(ws_connection.call_args.kwargs.get("timeout"))

    @mock.patch.object(listener_module, "connect_to_stomp_server")
    def test_watchdog_reconnect_passes_a_connect_timeout(self, connect):
        listener = WaldurListener(mock.Mock(), "q", "u", "p", mock.Mock(), mock.Mock(), "ua")

        listener.reconnect(max_retries=1)

        self.assertTrue(connect.call_args.kwargs.get("connect_timeout"))


# ---------------------------------------------------------------------------
# 6. Quieter logs and a threshold beyond the listener's own retry window
# ---------------------------------------------------------------------------


class TestNoiseAndDefaults(unittest.TestCase):
    def test_no_warning_while_listener_is_already_reconnecting(self):
        offering = _offering()
        connection = _FakeConnection()
        listener = WaldurListener(connection, "q", "u", "p", mock.Mock(), offering, "ua")
        connection.set_listener(WALDUR_LISTENER_NAME, listener)
        consumers_map = {(offering.name, offering.uuid): [(connection, mock.Mock(), offering)]}

        listener._reconnect_lock.acquire()
        try:
            with _Stack().active(), mock.patch.object(watchdog_module, "logger") as log:
                _watchdog(consumers_map, [offering]).check(1000.0)
        finally:
            listener._reconnect_lock.release()

        log.warning.assert_not_called()

    def test_default_threshold_exceeds_listener_retry_window(self):
        window = sum(
            min(BACKOFF_INITIAL * 2**attempt, BACKOFF_MAX) * (1 + BACKOFF_JITTER)
            for attempt in range(RECONNECT_MAX_RETRIES)
        )
        self.assertGreater(WALDUR_SITE_AGENT_STOMP_UNHEALTHY_AFTER_MINUTES * 60, window)
