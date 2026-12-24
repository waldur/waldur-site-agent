"""Required fields of Waldur API responses: a clear error instead of a placeholder."""

from unittest import mock
from uuid import uuid4

import pytest
from waldur_api_client.models.resource import Resource
from waldur_api_client.models.resource_offering_plugin_options import (
    ResourceOfferingPluginOptions,
)
from waldur_api_client.types import UNSET

from waldur_site_agent.backend.exceptions import MissingApiFieldError
from waldur_site_agent.common.api_values import present
from waldur_site_agent.common.processors import OfferingOrderProcessor


@pytest.mark.parametrize("value", [UNSET, None])
def test_missing_value_names_the_field(value) -> None:
    with pytest.raises(MissingApiFieldError, match=r"resource\.slug"):
        present(value, "resource.slug")


@pytest.mark.parametrize("value", ["", 0, False, [], "slug"])
def test_a_value_waldur_sent_is_kept(value) -> None:
    """Empty is not missing: only an absent field or null is an error."""
    assert present(value, "resource.slug") is value


def _order_processor() -> OfferingOrderProcessor:
    processor = OfferingOrderProcessor.__new__(OfferingOrderProcessor)
    processor.offering = mock.Mock(backend_settings={})
    processor.waldur_rest_client = mock.Mock()
    processor.resource_backend = mock.Mock(supports_async_orders=False)
    return processor


@pytest.mark.parametrize(
    ("policy", "missing"),
    [("resource_name", "resource.slug"), ("project_slug", "resource.project_slug")],
)
def test_no_account_is_created_without_the_slug_it_is_named_after(policy, missing) -> None:
    processor = _order_processor()
    options = ResourceOfferingPluginOptions()
    options.additional_properties["account_name_generation_policy"] = policy
    resource = Resource(uuid=uuid4(), offering_plugin_options=options)

    with pytest.raises(MissingApiFieldError, match=missing):
        processor._create_resource_with_uniqueness_check(resource, {})

    processor.resource_backend.create_resource_with_id.assert_not_called()


@pytest.mark.parametrize(
    ("project_slug", "passed"), [("project-1", {"project_slug": "project-1"}), (UNSET, {})]
)
def test_termination_names_the_project_only_when_known(project_slug, passed) -> None:
    """The backend cleans up the project's account by this slug, so it gets no placeholder."""
    processor = _order_processor()
    order = mock.Mock(marketplace_resource_uuid=uuid4(), project_slug=project_slug)

    with mock.patch(
        "waldur_site_agent.common.processors.marketplace_provider_resources_retrieve"
    ) as retrieve:
        assert processor._process_terminate_order(order) is True

    processor.resource_backend.delete_resource.assert_called_once_with(
        retrieve.sync.return_value, **passed
    )


def test_an_order_without_a_resource_changes_nothing() -> None:
    processor = _order_processor()
    order = mock.Mock(marketplace_resource_uuid=UNSET)

    for process in (
        processor._process_create_order,
        processor._process_update_order,
        processor._process_terminate_order,
    ):
        with pytest.raises(MissingApiFieldError, match=r"order\.marketplace_resource_uuid"):
            process(order)

    assert not processor.waldur_rest_client.mock_calls
    processor.resource_backend.delete_resource.assert_not_called()
