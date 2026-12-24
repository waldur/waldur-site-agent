import uuid
from datetime import datetime, timezone
from typing import Any
from unittest import mock
from uuid import UUID

from waldur_api_client.models.resource_api_key_status import ResourceApiKeyStatus
from waldur_api_client.models.user_me import UserMe
from waldur_api_client.types import UNSET

from waldur_site_agent.backend.backends import BaseBackend
from waldur_site_agent.common.structures import Offering


def user_me_api_response(
    *,
    base_url: str = "https://waldur.example.com",
    user_uuid: UUID | None = None,
    **overrides: Any,
) -> dict[str, Any]:
    """JSON body for GET /api/users/me/ that satisfies UserMe.from_dict."""
    uid = user_uuid or uuid.uuid4()
    payload: dict[str, Any] = {
        "url": f"{base_url}/api/users/{uid}/",
        "uuid": str(uid),
        "username": "test",
        "full_name": "Test User",
        "email": "test@example.com",
        "civil_number": None,
        "token": "token",
        "token_expires_at": None,
        "registration_method": "default",
        "date_joined": datetime(2024, 1, 1, tzinfo=timezone.utc).isoformat(),
        "agreement_date": None,
        "permissions": [],
        "requested_email": None,
        "affiliations": [],
        "identity_provider_name": "",
        "identity_provider_label": "",
        "identity_provider_management_url": "",
        "identity_provider_fields": [],
        "identity_source": "",
        "should_protect_user_details": False,
        "has_active_session": True,
        "has_usable_password": True,
        "ip_address": "127.0.0.1",
        "attribute_sources": {},
        "active_isds": [],
        "profile_completeness": {
            "is_complete": True,
            "missing_fields": [],
            "mandatory_fields": [],
            "enforcement_enabled": False,
        },
        "is_staff": False,
    }
    payload.update(overrides)
    UserMe.from_dict(payload)
    return payload

OFFERING = Offering(
    waldur_offering_uuid="d629d5e4-5567-425d-a9cd-bdc1af67b32c",
    name="example-test-00",
    waldur_api_url="https://waldur.example.com/api/",
    waldur_api_token="9e1132b9616ebfe943ddf632ca32bbb7e1109a32",
    backend_type="slurm",
    order_processing_backend="slurm",
    membership_sync_backend="slurm",
    reporting_backend="slurm",
    backend_settings={
        "default_account": "root",
        "customer_prefix": "hpc_",
        "project_prefix": "hpc_",
        "allocation_prefix": "hpc_",
        "enable_user_homedir_account_creation": True,
    },
    backend_components={
        "cpu": {
            "limit": 10,
            "measured_unit": "k-Hours",
            "unit_factor": 60000,
            "accounting_type": "limit",
            "label": "CPU",
        },
        "mem": {
            "limit": 10,
            "measured_unit": "gb-Hours",
            "unit_factor": 61440,
            "accounting_type": "usage",
            "label": "RAM",
        },
    },
)


class ConcreteBackend(BaseBackend):
    """Minimal concrete subclass for testing BaseBackend.create_user_homedirs."""

    def ping(self, raise_exception=False):
        return True

    def list_backend_components(self):
        return []

    def list_components(self):
        return []

    def _get_usage_report(self, resource_backend_ids):
        return {}

    def _collect_resource_limits(self, waldur_resource):
        return {}, {}

    def _pre_create_resource(self, *args, **kwargs):
        pass

    def diagnostics(self):
        return {}

    def downscale_resource(self, *args, **kwargs):
        pass

    def get_resource_metadata(self, *args, **kwargs):
        return {}

    def pause_resource(self, *args, **kwargs):
        pass

    def restore_resource(self, *args, **kwargs):
        pass


ROW_FIELDS_OF_NEWER_WALDUR = ("spending_limits", "effective_models")


def api_key_row(**overrides: Any) -> ResourceApiKeyStatus:
    """A key as the provider listing returns it; ``overrides`` are its JSON fields."""
    payload: dict[str, Any] = {
        "uuid": str(uuid.uuid4()),
        "resource_uuid": str(uuid.uuid4()),
        "resource_name": "Resource 1",
        "resource_backend_id": "res-1",
        "offering_uuid": str(uuid.uuid4()),
        "offering_name": "Offering 1",
        "customer_uuid": str(uuid.uuid4()),
        "customer_name": "Customer 1",
        "project_uuid": str(uuid.uuid4()),
        "project_name": "Project 1",
        "resource_plan_uuid": None,
        "resource_spending_limits": {},
        "client_id": "",
        "state": "OK",
        "pending_action": "",
        "error_message": "",
        "modified": datetime(2026, 1, 1, tzinfo=timezone.utc).isoformat(),
        "user_uuid": None,
        "user_full_name": None,
        "limits": None,
        "spending_limits": None,
        "spending_limit_status": None,
        "allowed_models": None,
        "effective_models": None,
        "estimated_cost": None,
        "limit_resumes_at": None,
        "current_usages": None,
        "usage_period": None,
        "paused_by_limit": None,
    }
    payload.update(overrides)
    row = ResourceApiKeyStatus.from_dict(payload)
    # The client requires these, but a Waldur that predates them omits them, and
    # the agent reads their absence (UNSET) as that older Waldur. Rows stand for
    # it unless a test passes the field.
    for name in ROW_FIELDS_OF_NEWER_WALDUR:
        if name not in overrides:
            setattr(row, name, UNSET)
    return row


def key_listing(rows: list[ResourceApiKeyStatus]) -> Any:
    """A stand-in for the key listing endpoint, serving ``rows`` by the state filter."""

    def _sync_all(**filters: Any) -> list[ResourceApiKeyStatus]:
        states = filters.get("state") or []
        return [row for row in rows if row.state in states]

    listing = mock.Mock()
    listing.sync_all.side_effect = _sync_all
    return listing
