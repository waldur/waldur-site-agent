"""Tests for the whole-order update hook and the async-completion hook.

A backend that sets ``handles_update_orders`` receives the UPDATE order as a
whole through ``update_resource``; an async backend can return a remote ID and
have it tracked like an async creation. ``on_async_order_done`` runs once when
an async CREATE or UPDATE finishes successfully.
"""

from unittest import mock
from uuid import UUID

import pytest
from waldur_api_client.models.request_types import RequestTypes

from waldur_site_agent.backend.exceptions import BackendError, BackendNotReadyError
from waldur_site_agent.common.processors import OfferingOrderProcessor

PROCESSORS = "waldur_site_agent.common.processors"


@pytest.fixture()
def order():
    order = mock.Mock()
    order.uuid = UUID("22222222-2222-2222-2222-222222222222")
    order.type_ = RequestTypes.UPDATE
    order.resource_name = "team-a"
    order.marketplace_resource_uuid = UUID("33333333-3333-3333-3333-333333333333")
    order.backend_id = ""
    return order


@pytest.fixture()
def processor():
    processor = OfferingOrderProcessor.__new__(OfferingOrderProcessor)
    processor.waldur_rest_client = mock.Mock()
    processor.resource_backend = mock.Mock()
    processor.resource_backend.supports_async_orders = True
    processor.resource_backend.handles_update_orders = True
    processor.resource_backend.failed_pending_order_prefix = None
    return processor


@mock.patch(f"{PROCESSORS}.marketplace_orders_set_backend_id")
@mock.patch(f"{PROCESSORS}.marketplace_provider_resources_retrieve")
def test_whole_update_order_goes_to_update_resource(mock_retrieve, mock_set_id, processor, order):
    processor.resource_backend.update_resource.return_value = "4711"

    assert processor._process_update_order(order) is False

    resource = mock_retrieve.sync.return_value
    processor.resource_backend.update_resource.assert_called_once_with(resource, order)
    processor.resource_backend.set_resource_limits.assert_not_called()
    processor.resource_backend.update_resource_options.assert_not_called()
    assert mock_set_id.sync.call_args.kwargs["body"].backend_id == "4711"


@mock.patch(f"{PROCESSORS}.marketplace_orders_set_backend_id")
@mock.patch(f"{PROCESSORS}.marketplace_provider_resources_retrieve")
def test_synchronous_whole_update_completes_the_order(mock_retrieve, mock_set_id, processor, order):
    processor.resource_backend.update_resource.return_value = None

    assert processor._process_update_order(order) is True
    mock_set_id.sync.assert_not_called()


@mock.patch(f"{PROCESSORS}.marketplace_provider_resources_retrieve")
def test_finished_async_update_calls_the_completion_hook(mock_retrieve, processor, order):
    order.backend_id = "4711"
    processor.resource_backend.check_pending_order.return_value = True

    assert processor._process_update_order(order) is True

    processor.resource_backend.on_async_order_done.assert_called_once_with(
        order, mock_retrieve.sync.return_value, processor.waldur_rest_client
    )
    processor.resource_backend.update_resource.assert_not_called()


@mock.patch(f"{PROCESSORS}.marketplace_provider_resources_retrieve")
def test_running_async_update_does_not_call_the_completion_hook(mock_retrieve, processor, order):
    order.backend_id = "4711"
    processor.resource_backend.check_pending_order.return_value = False

    assert processor._process_update_order(order) is False

    processor.resource_backend.on_async_order_done.assert_not_called()


@mock.patch(f"{PROCESSORS}.marketplace_provider_resources_retrieve")
def test_finished_async_create_calls_the_completion_hook(mock_retrieve, processor, order):
    order.type_ = RequestTypes.CREATE
    order.backend_id = "4711"
    processor.resource_backend.check_pending_order.return_value = True

    assert processor._process_create_order(order) is True

    processor.resource_backend.on_async_order_done.assert_called_once_with(
        order, mock_retrieve.sync.return_value, processor.waldur_rest_client
    )


@mock.patch(f"{PROCESSORS}.marketplace_orders_set_backend_id")
def test_a_failed_async_order_keeps_its_backend_id_by_default(mock_set_id, processor, order):
    order.backend_id = "4711"
    processor.resource_backend.check_pending_order.side_effect = BackendError("failed")

    with pytest.raises(BackendError):
        processor._poll_async_target_order(order)
    mock_set_id.sync.assert_not_called()


@mock.patch(f"{PROCESSORS}.marketplace_orders_set_backend_id")
def test_a_failed_async_order_is_marked_when_the_backend_opts_in(mock_set_id, processor, order):
    processor.resource_backend.failed_pending_order_prefix = "failed:"
    order.backend_id = "update:4711"
    processor.resource_backend.check_pending_order.side_effect = BackendError("failed")

    with pytest.raises(BackendError):
        processor._poll_async_target_order(order)
    assert mock_set_id.sync.call_args.kwargs["body"].backend_id == "failed:update:4711"


@mock.patch(f"{PROCESSORS}.marketplace_orders_set_backend_id")
def test_a_not_ready_backend_does_not_mark_the_order(mock_set_id, processor, order):
    processor.resource_backend.failed_pending_order_prefix = "failed:"
    order.backend_id = "update:4711"
    processor.resource_backend.check_pending_order.side_effect = BackendNotReadyError("later")

    with pytest.raises(BackendNotReadyError):
        processor._poll_async_target_order(order)
    mock_set_id.sync.assert_not_called()


@mock.patch(f"{PROCESSORS}.marketplace_orders_set_backend_id")
@mock.patch(f"{PROCESSORS}.marketplace_provider_resources_retrieve")
def test_a_retried_order_with_a_failed_marker_runs_again(mock_retrieve, mock_set_id, processor, order):
    processor.resource_backend.failed_pending_order_prefix = "failed:"
    order.backend_id = "failed:update:4711"
    processor.resource_backend.update_resource.return_value = "update:4712"

    assert processor._process_update_order(order) is False

    processor.resource_backend.check_pending_order.assert_not_called()
    assert mock_set_id.sync.call_args.kwargs["body"].backend_id == "update:4712"
