"""How the core keeps one resource apart from another on a shared backend.

The backend-id uniqueness check, the Waldur client handed to a backend that asks for
it, and the resource UUID passed to a backend that takes it.
"""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any
from unittest import mock

import pytest

from waldur_site_agent.backend.exceptions import BackendError
from waldur_site_agent.common.processors import OfferingOrderProcessor

PROCESSORS = "waldur_site_agent.common.processors"


def _processor(settings: dict, backend: object) -> Any:  # noqa: ANN401
    processor: Any = OfferingOrderProcessor.__new__(OfferingOrderProcessor)
    processor.offering = SimpleNamespace(
        backend_settings=settings, uuid="off-uuid", api_uuid=uuid.uuid4()
    )
    processor.resource_backend = backend
    processor.waldur_rest_client = mock.sentinel.client
    return processor


@mock.patch(f"{PROCESSORS}.marketplace_provider_offerings_check_unique_backend_id")
def test_skipped_when_neither_the_offering_nor_the_backend_asks(mock_check) -> None:
    processor = _processor({}, SimpleNamespace())

    assert processor._check_backend_id_uniqueness("proj") is True
    mock_check.sync.assert_not_called()


@mock.patch(f"{PROCESSORS}.marketplace_provider_offerings_check_unique_backend_id")
def test_checked_when_the_backend_requires_it(mock_check) -> None:
    mock_check.sync.return_value = SimpleNamespace(is_unique=False)
    processor = _processor({}, SimpleNamespace(requires_unique_backend_id=True))

    assert processor._check_backend_id_uniqueness("proj") is False
    mock_check.sync.assert_called_once()


@mock.patch(f"{PROCESSORS}.marketplace_provider_offerings_check_unique_backend_id")
def test_a_mock_backends_flag_does_not_count(mock_check) -> None:
    processor = _processor({}, mock.Mock())

    assert processor._check_backend_id_uniqueness("proj") is True
    mock_check.sync.assert_not_called()


def test_the_offering_setting_still_turns_it_on() -> None:
    processor = _processor({"check_backend_id_uniqueness": True}, SimpleNamespace())

    assert processor._backend_id_uniqueness_enabled() is True


@mock.patch(f"{PROCESSORS}.marketplace_provider_offerings_check_unique_backend_id")
def test_a_taken_slug_id_fails_at_once_rather_than_retrying_the_same_id(mock_check) -> None:
    """Under slug naming the next attempt would derive the same id again."""
    mock_check.sync.return_value = SimpleNamespace(is_unique=False)
    backend = mock.Mock(requires_unique_backend_id=True)
    backend._get_resource_backend_id.return_value = "proj"
    processor = _processor({}, backend)
    resource = SimpleNamespace(
        slug="proj",
        project_slug="team",
        offering_plugin_options=SimpleNamespace(additional_properties={}),
    )

    with pytest.raises(BackendError, match="already used"):
        processor._create_resource_with_uniqueness_check(resource, {})

    mock_check.sync.assert_called_once()
    backend.create_resource_with_id.assert_not_called()


def test_a_backend_that_wants_the_waldur_client_is_handed_it() -> None:
    backend = mock.Mock(wants_waldur_client=True)
    _processor({}, backend)._bind_backend_client()

    backend.bind_waldur_client.assert_called_once_with(mock.sentinel.client)


def test_a_backend_that_does_not_ask_is_not_handed_it() -> None:
    backend = mock.Mock()  # a Mock's flag is not literally True
    _processor({}, backend)._bind_backend_client()

    backend.bind_waldur_client.assert_not_called()


def test_resource_uuid_kwargs_only_for_a_backend_that_takes_them() -> None:
    from waldur_site_agent.common import utils  # noqa: PLC0415

    resource = SimpleNamespace(uuid=uuid.UUID(int=7))
    assert utils.resource_uuid_kwargs(SimpleNamespace(takes_resource_uuid=True), resource) == {
        "resource_uuid": uuid.UUID(int=7).hex
    }
    assert utils.resource_uuid_kwargs(mock.Mock(), resource) == {}
    assert utils.resource_uuid_kwargs(SimpleNamespace(takes_resource_uuid=True), object()) == {}


def test_the_status_sync_hands_a_backend_that_takes_it_the_resources_uuid() -> None:
    from waldur_site_agent.common.processors import OfferingMembershipProcessor  # noqa: PLC0415

    backend = mock.Mock(takes_resource_uuid=True)
    backend.get_resource_metadata.return_value = {}
    processor: Any = OfferingMembershipProcessor.__new__(OfferingMembershipProcessor)
    processor.resource_backend = backend
    resource = SimpleNamespace(
        name="r",
        backend_id="team",
        uuid=uuid.UUID(int=7),
        paused=True,
        downscaled=False,
        backend_metadata=SimpleNamespace(to_dict=dict),
    )

    processor._sync_resource_status(resource)

    backend.pause_resource.assert_called_once_with("team", resource_uuid=uuid.UUID(int=7).hex)


@mock.patch(f"{PROCESSORS}.marketplace_provider_resources_retrieve")
def test_an_update_order_hands_a_backend_that_takes_it_the_resources_uuid(mock_retrieve) -> None:
    backend = mock.Mock(
        takes_resource_uuid=True, supports_async_orders=False, handles_update_orders=False
    )
    backend.has_prepaid_components.return_value = False
    backend.set_resource_limits.return_value = None
    mock_retrieve.sync.return_value = SimpleNamespace(
        name="r",
        backend_id="team",
        uuid=uuid.UUID(int=7),
        limits=SimpleNamespace(to_dict=lambda: {"token_cost": 10}),
    )
    processor: Any = OfferingOrderProcessor.__new__(OfferingOrderProcessor)
    processor.resource_backend = backend
    processor.waldur_rest_client = mock.sentinel.client
    processor._poll_async_target_order = lambda _order: None
    order = SimpleNamespace(
        resource_name="r",
        marketplace_resource_uuid="res",
        limits=SimpleNamespace(to_dict=lambda: {"token_cost": 20}),
        uuid="order",
    )

    processor._process_update_order(order)

    backend.set_resource_limits.assert_called_once_with(
        "team", {"token_cost": 20}, resource_uuid=uuid.UUID(int=7).hex
    )


def test_the_pause_before_a_key_create_carries_the_resources_uuid() -> None:
    from waldur_site_agent.common import resource_api_keys  # noqa: PLC0415

    backend = mock.Mock(takes_resource_uuid=True)
    resource = SimpleNamespace(uuid=uuid.UUID(int=7), paused=True, downscaled=False)

    resource_api_keys._apply_resource_pause(backend, resource, "team")

    backend.pause_resource.assert_called_once_with("team", resource_uuid=uuid.UUID(int=7).hex)


def test_the_pause_before_a_key_create_keeps_other_backends_signatures() -> None:
    from waldur_site_agent.common import resource_api_keys  # noqa: PLC0415

    backend = mock.Mock()
    resource = SimpleNamespace(uuid=uuid.UUID(int=7), paused=False, downscaled=False)

    resource_api_keys._apply_resource_pause(backend, resource, "team")

    backend.restore_resource.assert_called_once_with("team")


@mock.patch("waldur_site_agent.event_processing.handlers.common_utils.get_release_capable_username_backend")
@mock.patch("waldur_site_agent.event_processing.handlers.common_processors.fetch_offering_resources")
@mock.patch("waldur_site_agent.event_processing.handlers.common_utils.get_backend_for_offering")
def test_the_offering_user_teardown_hands_the_backend_its_waldur_client(
    mock_get_backend, mock_fetch, mock_username
) -> None:
    from waldur_site_agent.event_processing import handlers  # noqa: PLC0415

    backend = mock.Mock(wants_waldur_client=True)
    backend.pull_resources.side_effect = RuntimeError("stop after the pull")
    mock_get_backend.return_value = (backend, "1.0")
    offering = SimpleNamespace(name="o", membership_sync_backend="litellm")

    handlers.process_offering_user_deletions(offering, mock.sentinel.client, [mock.Mock()])  # type: ignore[arg-type]

    backend.bind_waldur_client.assert_called_once_with(mock.sentinel.client)
