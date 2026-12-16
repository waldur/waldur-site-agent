"""Offering releases: what the agent reports to Waldur and how it handles release orders.

In Waldur a resource's release is the reserved option ``release_version``. A create
order names it in its attributes; a release change is an update order whose
``new_options`` hold only ``{"release_version": <target>}``. Waldur lets a site-agent
offering's resources change release only while its agents report the ``release_changes``
capability, and the agent must never complete a release order it did not carry out.
"""

from __future__ import annotations

import uuid
from unittest import mock

import pytest
from waldur_api_client.models.order_details_attributes import OrderDetailsAttributes
from waldur_api_client.models.resource_options_type_0 import ResourceOptionsType0
from waldur_api_client.types import UNSET

from waldur_site_agent.backend.backends import BaseBackend
from waldur_site_agent.backend.exceptions import BackendError
from waldur_site_agent.common import structures
from waldur_site_agent.common.agent_identity_management import AgentIdentityManager
from waldur_site_agent.common.processors import (
    RELEASE_CHANGES_CAPABILITY,
    OfferingMembershipProcessor,
    OfferingOrderProcessor,
    _resource_release,
)

OFFERING_UUID = "11111111-1111-1111-1111-111111111111"
RETRIEVE = "waldur_site_agent.common.processors.marketplace_provider_resources_retrieve.sync"
REGISTER = (
    "waldur_site_agent.common.agent_identity_management."
    "marketplace_site_agent_services_register_processor.sync"
)
BACKEND_CLASS = "waldur_site_agent.common.utils.get_backend_class_for_offering"


class ReleasesBackend(BaseBackend):
    supports_release_changes = True


class PlainBackend(BaseBackend):
    pass


def make_offering(**extra):
    return structures.Offering(
        name="cluster",
        waldur_offering_uuid=OFFERING_UUID,
        waldur_api_url="https://waldur.example.com/api/",
        waldur_api_token="test-token",
        backend_type="slurm",
        order_processing_backend="slurm",
        **extra,
    )


def bare(processor_class, offering, backend=None):
    """A processor without its network-bound constructor."""
    processor = processor_class.__new__(processor_class)
    processor.offering = offering
    processor.waldur_rest_client = mock.Mock()
    processor.resource_backend = backend if backend is not None else mock.Mock()
    processor.resource_backend_version = "1.0.0"
    return processor


# Only the class-level flag is read, so the abstract backend API need not exist.
ReleasesBackend.__abstractmethods__ = frozenset()
PlainBackend.__abstractmethods__ = frozenset()


def backend_of(backend_class):
    """An instance of the class that skips BaseBackend's constructor."""
    return backend_class.__new__(backend_class)


# --- What the agent reports ---------------------------------------------------


class TestCapabilities:
    def test_reported_when_the_backend_supports_them_and_the_offering_enables_them(self):
        processor = bare(
            OfferingOrderProcessor,
            make_offering(release_changes_enabled=True),
            backend_of(ReleasesBackend),
        )

        assert processor.capabilities() == [RELEASE_CHANGES_CAPABILITY]

    def test_not_reported_while_the_offering_leaves_them_off(self):
        """Off by default: a backend that can does not do so until the provider says so."""
        processor = bare(OfferingOrderProcessor, make_offering(), backend_of(ReleasesBackend))

        assert processor.capabilities() == []

    def test_not_reported_for_a_backend_without_support(self):
        processor = bare(
            OfferingOrderProcessor,
            make_offering(release_changes_enabled=True),
            backend_of(PlainBackend),
        )

        assert processor.capabilities() == []

    @pytest.mark.parametrize(("order_backend", "expected"), [
        (ReleasesBackend, [RELEASE_CHANGES_CAPABILITY]),
        (PlainBackend, []),
        (None, []),
    ])
    def test_a_membership_processor_reports_what_the_order_backend_does(self, order_backend, expected):
        """An event service registers membership processors too, and Waldur checks them all."""
        processor = bare(
            OfferingMembershipProcessor,
            make_offering(release_changes_enabled=True),
            backend_of(PlainBackend),
        )

        with mock.patch(BACKEND_CLASS, return_value=order_backend) as backend_class:
            assert processor.capabilities() == expected

        backend_class.assert_called_once_with(processor.offering)

    def test_registration_sends_the_capabilities(self):
        processor = bare(
            OfferingOrderProcessor,
            make_offering(release_changes_enabled=True),
            backend_of(ReleasesBackend),
        )

        with mock.patch.object(AgentIdentityManager, "register_processor") as register:
            processor.register(mock.Mock())

        assert register.call_args.kwargs["capabilities"] == [RELEASE_CHANGES_CAPABILITY]

    @pytest.mark.parametrize(("capabilities", "sent"), [
        ([RELEASE_CHANGES_CAPABILITY], [RELEASE_CHANGES_CAPABILITY]),
        # Waldur replaces the stored list, so an empty one withdraws an earlier report.
        ([], []),
        (None, []),
    ])
    def test_the_request_carries_the_list(self, capabilities, sent):
        manager = AgentIdentityManager.__new__(AgentIdentityManager)
        manager.waldur_rest_client = mock.Mock()
        service = mock.Mock()
        service.uuid = uuid.uuid4()

        with mock.patch(REGISTER) as register:
            manager.register_processor(
                service, "OfferingOrderProcessor", "slurm", "1.0", capabilities=capabilities
            )

        assert register.call_args.kwargs["body"].to_dict()["capabilities"] == sent


# --- Release changes ----------------------------------------------------------


def make_update_order(new_options, old_options=None):
    order = mock.Mock()
    order.uuid = "order-1"
    order.resource_name = "res"
    order.marketplace_resource_uuid = "res-uuid"
    order.attributes = OrderDetailsAttributes.from_dict(
        {"old_options": old_options or {}, "new_options": new_options}
    )
    order.limits = None
    return order


def make_processor(carries_out=True, applied=True, handles_update_orders=False):
    processor = mock.Mock()
    processor.offering.name = "cluster"
    processor._poll_async_target_order.return_value = None
    processor.carries_out_release_changes.return_value = carries_out
    processor.resource_backend.update_resource_options.return_value = applied
    processor.resource_backend.handles_update_orders = handles_update_orders
    processor.resource_backend.update_resource.return_value = None
    processor.resource_backend.supports_async_orders = False
    return processor


@pytest.fixture
def waldur_resource():
    resource = mock.Mock()
    resource.name = "res"
    with mock.patch(RETRIEVE, return_value=resource):
        yield resource


RELEASE_CHANGE = {"release_version": "v1.1.0"}


class TestReleaseChange:
    def test_a_supporting_backend_moves_the_resource_and_the_order_is_done(self, waldur_resource):
        processor = make_processor()
        order = make_update_order(RELEASE_CHANGE, {"release_version": "v1.0.0"})

        assert OfferingOrderProcessor._process_update_order(processor, order) is True

        processor.resource_backend.update_resource_options.assert_called_once_with(
            waldur_resource, {"release_version": "v1.1.0"}
        )

    def test_a_failed_move_fails_the_order(self, waldur_resource):
        processor = make_processor()
        processor.resource_backend.update_resource_options.side_effect = BackendError(
            "upgrade to v1.1.0 failed"
        )

        with pytest.raises(BackendError, match="upgrade to v1.1.0 failed"):
            OfferingOrderProcessor._process_update_order(processor, make_update_order(RELEASE_CHANGE))

    def test_a_backend_that_does_not_act_fails_the_order(self, waldur_resource):
        """Never done without the move: Waldur would record a release the resource does not run."""
        processor = make_processor(applied=False)

        with pytest.raises(BackendError, match="did not move the resource res to release v1.1.0"):
            OfferingOrderProcessor._process_update_order(processor, make_update_order(RELEASE_CHANGE))

    def test_an_agent_without_release_changes_fails_the_order_untouched(self, waldur_resource):
        processor = make_processor(carries_out=False)

        with pytest.raises(BackendError, match="does not carry out release changes"):
            OfferingOrderProcessor._process_update_order(processor, make_update_order(RELEASE_CHANGE))

        processor.resource_backend.update_resource_options.assert_not_called()

    def test_a_backend_handling_whole_update_orders_is_guarded_too(self, waldur_resource):
        processor = make_processor(carries_out=False, handles_update_orders=True)

        with pytest.raises(BackendError, match="does not carry out release changes"):
            OfferingOrderProcessor._process_update_order(processor, make_update_order(RELEASE_CHANGE))

        processor.resource_backend.update_resource.assert_not_called()

    def test_a_backend_handling_whole_update_orders_gets_the_release_change(self, waldur_resource):
        processor = make_processor(handles_update_orders=True)
        order = make_update_order(RELEASE_CHANGE)

        assert OfferingOrderProcessor._process_update_order(processor, order) is True

        processor.resource_backend.update_resource.assert_called_once_with(waldur_resource, order)

    def test_other_options_keep_completing_without_release_support(self, waldur_resource):
        processor = make_processor(carries_out=False, applied=False)

        assert (
            OfferingOrderProcessor._process_update_order(processor, make_update_order({"note": "x"}))
            is True
        )


# --- Creating on a release ----------------------------------------------------


def make_create_order():
    order = mock.Mock()
    order.uuid = "order-1"
    order.marketplace_resource_uuid = uuid.uuid4()
    # A RESTORE order carries the attributes the resource was created with; the
    # agent does not read the release from them.
    order.attributes = OrderDetailsAttributes.from_dict({"release_version": "v1.0.0"})
    return order


def make_resource(options):
    resource = mock.Mock(backend_id="")
    resource.name = "res"
    resource.options = ResourceOptionsType0.from_dict(options) if options is not None else UNSET
    return resource


def use_real_release_checks(processor, backend_class):
    """Run the processor's own checks, with release_changes_enabled off."""
    real = bare(OfferingOrderProcessor, make_offering(), backend_of(backend_class))
    processor.carries_out_release_changes.side_effect = real.carries_out_release_changes
    processor.backend_supports_releases.side_effect = real.backend_supports_releases


class TestCreateOnRelease:
    @pytest.mark.parametrize(("options", "expected"), [
        ({"release_version": "v1.1.0", "size": 3}, "v1.1.0"),
        ({"size": 3}, ""),
        ({"release_version": ""}, ""),
        (None, ""),
    ])
    def test_reads_the_release_from_the_resource_options(self, options, expected):
        assert _resource_release(make_resource(options)) == expected

    def test_a_supporting_backend_with_the_setting_off_fails_the_order_before_creating(self):
        """Also a restore of a resource moved to a release since its order was placed."""
        processor = make_processor()
        use_real_release_checks(processor, ReleasesBackend)

        with mock.patch(RETRIEVE, return_value=make_resource({"release_version": "v1.1.0"})), \
                pytest.raises(BackendError, match="release v1.1.0"):
            OfferingOrderProcessor._process_create_order(processor, make_create_order())

        processor._create_resource.assert_not_called()
        processor.resource_backend.create_resource_with_id.assert_not_called()

    def test_a_backend_without_release_support_creates_with_a_warning(self, caplog):
        """The provider installs the release; Waldur warned them when they turned releases on."""
        processor = make_processor()
        use_real_release_checks(processor, PlainBackend)
        processor._create_resource.return_value = mock.Mock(pending_order_id="", backend_id="b-1")
        resource = make_resource({"release_version": "v1.1.0"})

        with mock.patch(RETRIEVE, return_value=resource), caplog.at_level("WARNING"):
            assert OfferingOrderProcessor._process_create_order(processor, make_create_order()) is True

        processor._create_resource.assert_called_once()
        assert "runs release v1.1.0" in caplog.text

    def test_a_restored_resource_is_created_again_with_a_warning(self, caplog):
        processor = make_processor()
        use_real_release_checks(processor, PlainBackend)
        processor.resource_backend.pull_resource.return_value = None
        resource = make_resource({"release_version": "v1.1.0"})
        resource.backend_id = "b-1"

        with mock.patch(RETRIEVE, return_value=resource), caplog.at_level("WARNING"):
            assert OfferingOrderProcessor._process_create_order(processor, make_create_order()) is True

        processor.resource_backend.create_resource_with_id.assert_called_once()
        assert "runs release v1.1.0" in caplog.text

    def test_an_existing_resource_completes_without_a_warning(self, caplog):
        """The order is processed again: the provider may have installed the release by now."""
        processor = make_processor(carries_out=False)
        processor.backend_supports_releases.return_value = False
        resource = make_resource({"release_version": "v1.1.0"})
        resource.backend_id = "b-1"

        with mock.patch(RETRIEVE, return_value=resource), caplog.at_level("WARNING"):
            assert OfferingOrderProcessor._process_create_order(processor, make_create_order()) is True

        processor._create_resource.assert_not_called()
        assert "runs release" not in caplog.text

    def test_a_supporting_backend_creates_the_resource(self):
        processor = make_processor()
        processor._create_resource.return_value = mock.Mock(pending_order_id="", backend_id="b-1")
        resource = make_resource({"release_version": "v1.1.0"})

        with mock.patch(RETRIEVE, return_value=resource):
            assert OfferingOrderProcessor._process_create_order(processor, make_create_order()) is True

        processor._create_resource.assert_called_once()
        assert processor._create_resource.call_args.args[0] is resource

    def test_a_resource_without_a_release_does_not_ask(self):
        processor = make_processor(carries_out=False)
        processor._create_resource.return_value = mock.Mock(pending_order_id="", backend_id="b-1")

        with mock.patch(RETRIEVE, return_value=make_resource({"size": 3})):
            assert OfferingOrderProcessor._process_create_order(processor, make_create_order()) is True

        processor.carries_out_release_changes.assert_not_called()
