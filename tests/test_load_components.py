"""Tests for load_components_to_waldur and _build_component_kwargs."""

from http import HTTPStatus
from unittest.mock import MagicMock, patch
from uuid import UUID

from waldur_api_client.models.billing_type_enum import BillingTypeEnum
from waldur_api_client.models.limit_period_enum import LimitPeriodEnum
from waldur_api_client.models.offering_component import OfferingComponent
from waldur_api_client.models.offering_component_request import OfferingComponentRequest
from waldur_api_client.models.update_offering_component_request import (
    UpdateOfferingComponentRequest,
)
from waldur_api_client.types import UNSET

from waldur_site_agent.common.structures import AccountingType, BackendComponent
from waldur_site_agent.common.utils import _build_component_kwargs, load_components_to_waldur


class TestBuildComponentKwargs:
    """Tests for _build_component_kwargs helper."""

    def test_extracts_known_optional_fields(self):
        component_info = {
            "measured_unit": "GB",
            "accounting_type": "usage",
            "label": "Storage",
            "description": "Block storage",
            "min_value": 0,
            "max_value": 1000,
            "max_available_limit": 500,
            "default_limit": 100,
            "article_code": "STOR-001",
            "is_boolean": False,
            "is_prepaid": True,
        }
        result = _build_component_kwargs(component_info)
        assert result == {
            "description": "Block storage",
            "min_value": 0,
            "max_value": 1000,
            "max_available_limit": 500,
            "default_limit": 100,
            "article_code": "STOR-001",
            "is_boolean": False,
            "is_prepaid": True,
        }

    def test_converts_limit_period_to_enum(self):
        component_info = {"limit_period": "month"}
        result = _build_component_kwargs(component_info)
        assert result == {"limit_period": LimitPeriodEnum.MONTH}

    def test_ignores_none_values(self):
        component_info = {
            "description": None,
            "min_value": None,
            "max_value": 100,
        }
        result = _build_component_kwargs(component_info)
        assert result == {"max_value": 100}

    def test_ignores_non_api_fields(self):
        component_info = {
            "measured_unit": "Hours",
            "accounting_type": "usage",
            "label": "CPU",
            "limit": 1000,
        }
        result = _build_component_kwargs(component_info)
        assert result == {}

    def test_empty_dict_returns_empty(self):
        result = _build_component_kwargs({})
        assert result == {}

    def test_zero_values_are_preserved(self):
        component_info = {"min_value": 0, "default_limit": 0}
        result = _build_component_kwargs(component_info)
        assert result == {"min_value": 0, "default_limit": 0}

    def test_extracts_prepaid_duration_fields(self):
        component_info = {
            "is_prepaid": True,
            "min_prepaid_duration": 1,
            "max_prepaid_duration": 12,
            "prepaid_duration_step": 1,
            "min_renewal_duration": 1,
            "max_renewal_duration": 12,
            "renewal_duration_step": 1,
        }
        result = _build_component_kwargs(component_info)
        assert result == {
            "is_prepaid": True,
            "min_prepaid_duration": 1,
            "max_prepaid_duration": 12,
            "prepaid_duration_step": 1,
            "min_renewal_duration": 1,
            "max_renewal_duration": 12,
            "renewal_duration_step": 1,
        }

    def test_ignores_none_prepaid_duration_fields(self):
        component_info = {
            "is_prepaid": True,
            "min_prepaid_duration": None,
            "max_prepaid_duration": 12,
        }
        result = _build_component_kwargs(component_info)
        assert result == {"is_prepaid": True, "max_prepaid_duration": 12}


def _make_offering_mock(components: list[OfferingComponent]) -> MagicMock:
    """Create a mock Waldur offering with the given components."""
    offering = MagicMock()
    offering.components = components
    return offering


def _make_existing_component(type_: str, uuid_hex: str = "aabbccdd11223344aabbccdd11223344"):
    """Create a mock OfferingComponent for an existing remote component."""
    comp = MagicMock(spec=OfferingComponent)
    comp.type_ = type_
    comp.uuid = UUID(uuid_hex)
    comp.limit_amount = 500
    comp.limit_period = UNSET
    return comp


class TestLoadComponentsToWaldurCreate:
    """Tests for creating new components via load_components_to_waldur."""

    @patch(
        "waldur_site_agent.common.utils."
        "marketplace_provider_offerings_create_offering_component"
    )
    @patch(
        "waldur_site_agent.common.utils."
        "marketplace_provider_offerings_retrieve"
    )
    def test_creates_component_with_extra_fields(self, mock_retrieve, mock_create):
        mock_retrieve.sync.return_value = _make_offering_mock([])

        components = {
            "cpu": BackendComponent(
                measured_unit="Hours",
                accounting_type=AccountingType.USAGE,
                label="CPU",
                min_value=1,
                max_value=1000,
                description="CPU time",
                article_code="CPU-001",
            ),
        }

        load_components_to_waldur(
            MagicMock(), "offering-uuid", "Test Offering", components
        )

        mock_create.sync_detailed.assert_called_once()
        body = mock_create.sync_detailed.call_args.kwargs["body"]
        assert isinstance(body, OfferingComponentRequest)
        assert body.min_value == 1
        assert body.max_value == 1000
        assert body.description == "CPU time"
        assert body.article_code == "CPU-001"

    @patch(
        "waldur_site_agent.common.utils."
        "marketplace_provider_offerings_create_offering_component"
    )
    @patch(
        "waldur_site_agent.common.utils."
        "marketplace_provider_offerings_retrieve"
    )
    def test_creates_component_without_extra_fields(self, mock_retrieve, mock_create):
        """Backward compatibility: configs without extra fields still work."""
        mock_retrieve.sync.return_value = _make_offering_mock([])

        components = {
            "ram": BackendComponent(
                measured_unit="GB",
                accounting_type=AccountingType.LIMIT,
                label="RAM",
            ),
        }

        load_components_to_waldur(
            MagicMock(), "offering-uuid", "Test Offering", components
        )

        mock_create.sync_detailed.assert_called_once()
        body = mock_create.sync_detailed.call_args.kwargs["body"]
        assert isinstance(body, OfferingComponentRequest)
        assert body.billing_type == BillingTypeEnum("limit")
        assert body.name == "RAM"
        assert body.measured_unit == "GB"

    @patch(
        "waldur_site_agent.common.utils."
        "marketplace_provider_offerings_create_offering_component"
    )
    @patch(
        "waldur_site_agent.common.utils."
        "marketplace_provider_offerings_retrieve"
    )
    def test_creates_component_with_limit_period(self, mock_retrieve, mock_create):
        mock_retrieve.sync.return_value = _make_offering_mock([])

        components = {
            "storage": BackendComponent(
                measured_unit="GB",
                accounting_type=AccountingType.USAGE,
                label="Storage",
                limit_period="annual",
            ),
        }

        load_components_to_waldur(
            MagicMock(), "offering-uuid", "Test Offering", components
        )

        body = mock_create.sync_detailed.call_args.kwargs["body"]
        assert body.limit_period == LimitPeriodEnum.ANNUAL


    @patch(
        "waldur_site_agent.common.utils."
        "marketplace_provider_offerings_create_offering_component"
    )
    @patch(
        "waldur_site_agent.common.utils."
        "marketplace_provider_offerings_retrieve"
    )
    def test_creates_component_with_prepaid_duration_fields(self, mock_retrieve, mock_create):
        mock_retrieve.sync.return_value = _make_offering_mock([])

        components = {
            "cpu": BackendComponent(
                measured_unit="k-Hours",
                accounting_type=AccountingType.USAGE,
                label="CPU",
                is_prepaid=True,
                min_prepaid_duration=1,
                max_prepaid_duration=12,
                prepaid_duration_step=1,
                min_renewal_duration=1,
                max_renewal_duration=12,
                renewal_duration_step=1,
            ),
        }

        load_components_to_waldur(
            MagicMock(), "offering-uuid", "Test Offering", components
        )

        body = mock_create.sync_detailed.call_args.kwargs["body"]
        assert isinstance(body, OfferingComponentRequest)
        assert body.is_prepaid is True
        assert body.min_prepaid_duration == 1
        assert body.max_prepaid_duration == 12
        assert body.prepaid_duration_step == 1
        assert body.min_renewal_duration == 1
        assert body.max_renewal_duration == 12
        assert body.renewal_duration_step == 1


class TestLoadComponentsToWaldurUpdate:
    """Tests for updating existing components via load_components_to_waldur."""

    @patch(
        "waldur_site_agent.common.utils."
        "marketplace_provider_offerings_update_offering_component"
    )
    @patch(
        "waldur_site_agent.common.utils."
        "marketplace_provider_offerings_retrieve"
    )
    def test_updates_usage_component_with_extra_fields(self, mock_retrieve, mock_update):
        existing = _make_existing_component("cpu")
        mock_retrieve.sync.return_value = _make_offering_mock([existing])

        components = {
            "cpu": BackendComponent(
                measured_unit="Hours",
                accounting_type=AccountingType.USAGE,
                label="CPU",
                limit=200,
                max_value=5000,
                is_prepaid=True,
                description="CPU hours",
            ),
        }

        load_components_to_waldur(
            MagicMock(), "offering-uuid", "Test Offering", components
        )

        mock_update.sync_detailed.assert_called_once()
        body = mock_update.sync_detailed.call_args.kwargs["body"]
        assert isinstance(body, UpdateOfferingComponentRequest)
        assert body.max_value == 5000
        assert body.is_prepaid is True
        assert body.description == "CPU hours"
        assert body.limit_amount == 200

    @patch(
        "waldur_site_agent.common.utils."
        "marketplace_provider_offerings_update_offering_component"
    )
    @patch(
        "waldur_site_agent.common.utils."
        "marketplace_provider_offerings_retrieve"
    )
    def test_updates_limit_type_components(self, mock_retrieve, mock_update):
        existing = _make_existing_component("ram")
        mock_retrieve.sync.return_value = _make_offering_mock([existing])

        components = {
            "ram": BackendComponent(
                measured_unit="GB",
                accounting_type=AccountingType.LIMIT,
                label="RAM",
                limit=1024,
                max_value=512,
            ),
        }

        load_components_to_waldur(
            MagicMock(), "offering-uuid", "Test Offering", components
        )

        mock_update.sync_detailed.assert_called_once()
        body = mock_update.sync_detailed.call_args.kwargs["body"]
        assert isinstance(body, UpdateOfferingComponentRequest)
        assert body.billing_type == BillingTypeEnum("limit")
        assert body.limit_amount == 1024
        assert body.max_value == 512

    @patch(
        "waldur_site_agent.common.utils."
        "marketplace_provider_offerings_update_offering_component"
    )
    @patch(
        "waldur_site_agent.common.utils."
        "marketplace_provider_offerings_retrieve"
    )
    def test_preserves_existing_limit_period_when_config_omits_it(
        self, mock_retrieve, mock_update
    ):
        existing = _make_existing_component("node")
        existing.limit_period = LimitPeriodEnum.QUARTERLY
        mock_retrieve.sync.return_value = _make_offering_mock([existing])

        components = {
            "node": BackendComponent(
                measured_unit="node hours",
                unit_factor_reporting=1,
                unit_factor=60,
                accounting_type=AccountingType.LIMIT,
                label="Compute",
            ),
        }

        load_components_to_waldur(
            MagicMock(), "offering-uuid", "Test Offering", components
        )

        body = mock_update.sync_detailed.call_args.kwargs["body"]
        assert isinstance(body, UpdateOfferingComponentRequest)
        assert body.limit_period == LimitPeriodEnum.QUARTERLY

    @patch(
        "waldur_site_agent.common.utils."
        "marketplace_provider_offerings_update_offering_component"
    )
    @patch(
        "waldur_site_agent.common.utils."
        "marketplace_provider_offerings_retrieve"
    )
    def test_configured_limit_period_overrides_existing_limit_period(
        self, mock_retrieve, mock_update
    ):
        existing = _make_existing_component("node")
        existing.limit_period = LimitPeriodEnum.QUARTERLY
        mock_retrieve.sync.return_value = _make_offering_mock([existing])

        components = {
            "node": BackendComponent(
                measured_unit="node hours",
                accounting_type=AccountingType.LIMIT,
                label="Compute",
                limit_period="month",
            ),
        }

        load_components_to_waldur(
            MagicMock(), "offering-uuid", "Test Offering", components
        )

        body = mock_update.sync_detailed.call_args.kwargs["body"]
        assert isinstance(body, UpdateOfferingComponentRequest)
        assert body.limit_period == LimitPeriodEnum.MONTH

    @patch(
        "waldur_site_agent.common.utils."
        "marketplace_provider_offerings_create_offering_component"
    )
    @patch(
        "waldur_site_agent.common.utils."
        "marketplace_provider_offerings_retrieve"
    )
    def test_new_component_without_limit_period_omits_limit_period(
        self, mock_retrieve, mock_create
    ):
        mock_retrieve.sync.return_value = _make_offering_mock([])

        components = {
            "node": BackendComponent(
                measured_unit="node hours",
                accounting_type=AccountingType.LIMIT,
                label="Compute",
            ),
        }

        load_components_to_waldur(
            MagicMock(), "offering-uuid", "Test Offering", components
        )

        body = mock_create.sync_detailed.call_args.kwargs["body"]
        assert isinstance(body, OfferingComponentRequest)
        assert body.limit_period is UNSET


_UTILS = "waldur_site_agent.common.utils."


class TestUnitFactorSync:
    """unit_factor reaches Waldur as the integer it stores, and only when the file sets it."""

    def test_whole_float_is_sent_as_int(self):
        result = _build_component_kwargs({"unit_factor": 60000.0}, "cpu")
        assert result == {"unit_factor": 60000}
        assert isinstance(result["unit_factor"], int)

    @patch(_UTILS + "logger")
    def test_fraction_is_left_out_with_a_warning(self, mock_logger):
        result = _build_component_kwargs({"unit_factor": 0.5, "max_value": 10}, "storage")
        assert result == {"max_value": 10}
        mock_logger.warning.assert_called_once()
        assert mock_logger.warning.call_args.args[1:] == ("storage", 0.5)

    @patch(_UTILS + "marketplace_provider_offerings_create_offering_component")
    @patch(_UTILS + "marketplace_provider_offerings_retrieve")
    def test_create_sends_declared_unit_factor(self, mock_retrieve, mock_create):
        mock_retrieve.sync.return_value = _make_offering_mock([])
        components = {
            "cpu": BackendComponent(
                measured_unit="k-Hours",
                accounting_type=AccountingType.LIMIT,
                label="CPU",
                unit_factor=60000,
            ),
        }

        load_components_to_waldur(MagicMock(), "offering-uuid", "Test Offering", components)

        body = mock_create.sync_detailed.call_args.kwargs["body"]
        assert body.to_dict()["unit_factor"] == 60000

    @patch(_UTILS + "marketplace_provider_offerings_update_offering_component")
    @patch(_UTILS + "marketplace_provider_offerings_retrieve")
    def test_update_sends_declared_unit_factor(self, mock_retrieve, mock_update):
        mock_retrieve.sync.return_value = _make_offering_mock([_make_existing_component("mem")])
        components = {
            "mem": BackendComponent(
                measured_unit="gb-Hours",
                accounting_type=AccountingType.LIMIT,
                label="Memory",
                unit_factor=61440.0,
            ),
        }

        load_components_to_waldur(MagicMock(), "offering-uuid", "Test Offering", components)

        body = mock_update.sync_detailed.call_args.kwargs["body"]
        assert body.to_dict()["unit_factor"] == 61440

    @patch(_UTILS + "marketplace_provider_offerings_update_offering_component")
    @patch(_UTILS + "marketplace_provider_offerings_retrieve")
    def test_update_without_declared_unit_factor_leaves_waldur_value(
        self, mock_retrieve, mock_update
    ):
        mock_retrieve.sync.return_value = _make_offering_mock([_make_existing_component("cpu")])
        components = {
            "cpu": BackendComponent(
                measured_unit="k-Hours", accounting_type=AccountingType.LIMIT, label="CPU"
            ),
        }

        load_components_to_waldur(MagicMock(), "offering-uuid", "Test Offering", components)

        body = mock_update.sync_detailed.call_args.kwargs["body"]
        assert body.unit_factor is UNSET
        assert "unit_factor" not in body.to_dict()


class TestRefusedComponentWrites:
    """A component write Waldur refuses is logged; the client does not raise on it."""

    @patch(_UTILS + "logger")
    @patch(_UTILS + "marketplace_provider_offerings_create_offering_component")
    @patch(_UTILS + "marketplace_provider_offerings_retrieve")
    def test_refused_create_is_logged(self, mock_retrieve, mock_create, mock_logger):
        mock_retrieve.sync.return_value = _make_offering_mock([])
        mock_create.sync_detailed.return_value = MagicMock(
            status_code=HTTPStatus.BAD_REQUEST,
            content=b'{"min_value": ["Ensure that there are no more than 2 decimal places."]}',
        )
        components = {
            "storage": BackendComponent(
                measured_unit="TB", accounting_type=AccountingType.LIMIT, label="Storage"
            ),
        }

        load_components_to_waldur(MagicMock(), "offering-uuid", "Test Offering", components)

        mock_logger.warning.assert_called_once()
        args = mock_logger.warning.call_args.args
        assert args[1:5] == ("create", "storage", "Test Offering", 400)
        assert "no more than 2 decimal places" in args[5]

    @patch(_UTILS + "logger")
    @patch(_UTILS + "marketplace_provider_offerings_update_offering_component")
    @patch(_UTILS + "marketplace_provider_offerings_retrieve")
    def test_refused_update_is_logged(self, mock_retrieve, mock_update, mock_logger):
        mock_retrieve.sync.return_value = _make_offering_mock([_make_existing_component("cpu")])
        mock_update.sync_detailed.return_value = MagicMock(
            status_code=HTTPStatus.BAD_REQUEST,
            content=b'{"unit_factor": ["A valid integer is required."]}',
        )
        components = {
            "cpu": BackendComponent(
                measured_unit="k-Hours", accounting_type=AccountingType.LIMIT, label="CPU"
            ),
        }

        load_components_to_waldur(MagicMock(), "offering-uuid", "Test Offering", components)

        mock_logger.warning.assert_called_once()
        args = mock_logger.warning.call_args.args
        assert args[1:5] == ("update", "cpu", "Test Offering", 400)
        assert "A valid integer is required" in args[5]

    @patch(_UTILS + "logger")
    @patch(_UTILS + "marketplace_provider_offerings_update_offering_component")
    @patch(_UTILS + "marketplace_provider_offerings_retrieve")
    def test_accepted_update_logs_no_warning(self, mock_retrieve, mock_update, mock_logger):
        mock_retrieve.sync.return_value = _make_offering_mock([_make_existing_component("cpu")])
        mock_update.sync_detailed.return_value = MagicMock(status_code=HTTPStatus.OK, content=b"")
        components = {
            "cpu": BackendComponent(
                measured_unit="k-Hours", accounting_type=AccountingType.LIMIT, label="CPU"
            ),
        }

        load_components_to_waldur(MagicMock(), "offering-uuid", "Test Offering", components)

        mock_logger.warning.assert_not_called()
