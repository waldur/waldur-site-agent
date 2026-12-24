"""The offering's UUID: a string as configured for names, a UUID for requests to Waldur."""

from unittest import mock
from uuid import UUID

import pytest
from waldur_api_client.models.offering_user import OfferingUser
from waldur_api_client.models.resource import Resource
from waldur_api_client.types import UNSET

from waldur_site_agent.backend import exceptions
from waldur_site_agent.common import structures, utils
from waldur_site_agent.common.configuration_check import identity_name

DASHED = "d629d5e4-5567-425d-a9cd-bdc1af67b32c"
HEX = DASHED.replace("-", "")


def _offering(waldur_offering_uuid: str) -> structures.Offering:
    return structures.Offering(
        name="Test offering",
        waldur_api_url="https://waldur.example.com/api/",
        waldur_api_token="test-token",
        waldur_offering_uuid=waldur_offering_uuid,
        backend_type="test",
    )


@pytest.mark.parametrize("configured", [DASHED, HEX])
def test_requests_take_the_uuid_however_it_is_configured(configured) -> None:
    assert _offering(configured).api_uuid == UUID(DASHED)


@pytest.mark.parametrize("configured", [DASHED, HEX])
def test_agent_identity_keeps_the_configured_spelling(configured) -> None:
    """Another spelling would register a second identity for a running agent."""
    assert identity_name(_offering(configured)) == f"agent-{configured}"


def test_a_value_that_is_not_a_uuid_names_the_offering() -> None:
    with pytest.raises(ValueError, match="Test offering is not a UUID: 'my-offering'"):
        _ = _offering("my-offering").api_uuid


@pytest.mark.parametrize(
    ("error_class", "handler", "endpoint"),
    [
        (
            exceptions.OfferingUserAccountLinkingRequiredError,
            utils._handle_account_linking_error,
            "marketplace_offering_users_set_pending_account_linking",
        ),
        (
            exceptions.OfferingUserAdditionalValidationRequiredError,
            utils._handle_validation_error,
            "marketplace_offering_users_set_pending_additional_validation",
        ),
    ],
)
@pytest.mark.parametrize(
    ("comment_url", "sent"),
    [
        (None, {"comment": "Link your account"}),
        (
            "https://example.com/link",
            {"comment": "Link your account", "comment_url": "https://example.com/link"},
        ),
    ],
)
def test_comment_url_is_left_out_when_the_backend_gives_none(
    error_class, handler, endpoint, comment_url, sent
) -> None:
    """Waldur refuses a null comment_url, which kept the user in the previous state."""
    user = OfferingUser(uuid=UUID(DASHED), user_email="user@example.com")
    with mock.patch.object(utils, endpoint) as set_pending:
        handler(user, error_class("Link your account", comment_url), mock.Mock())
    assert set_pending.sync_detailed.call_args.kwargs["body"].to_dict() == sent


def test_a_resource_without_uuid_does_not_stop_marking_the_others() -> None:
    resources = [Resource(name="no uuid", uuid=UNSET), Resource(name="ok", uuid=UUID(DASHED))]
    with mock.patch.object(utils, "marketplace_provider_resources_set_as_erred") as set_as_erred:
        utils.mark_waldur_resources_as_erred(mock.Mock(), resources, {})
    assert [call.kwargs["uuid"] for call in set_as_erred.sync_detailed.call_args_list] == [
        UUID(DASHED)
    ]
