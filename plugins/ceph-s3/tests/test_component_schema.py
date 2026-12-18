"""The component schema Waldur checks a ceph-s3 offering's components against."""

from __future__ import annotations

from importlib.metadata import entry_points

import pytest
from pydantic import ValidationError
from waldur_site_agent.common import plugin_catalogue
from waldur_site_agent_ceph_s3 import access
from waldur_site_agent_ceph_s3.rgw_reporting import ACCRUAL_UNITS
from waldur_site_agent_ceph_s3.schemas import CephS3ComponentSchema

BACKENDS = ("ceph_s3", "croit_usage", "rgw_usage")


def _storage_rule() -> dict:
    (rule,) = CephS3ComponentSchema.model_json_schema()["allOf"]
    return rule


def test_every_ceph_backend_registers_the_component_schema() -> None:
    schemas = {
        ep.name: ep.load() for ep in entry_points(group="waldur_site_agent.component_schemas")
    }
    for name in BACKENDS:
        assert schemas[name] is CephS3ComponentSchema


def test_the_catalogue_carries_it_for_every_ceph_backend() -> None:
    plugins = {p["name"]: p for p in plugin_catalogue.build_catalogue()["plugins"]}
    for name in BACKENDS:
        schema = plugins[name]["component_schema"]
        assert schema == CephS3ComponentSchema.model_json_schema()
        # Open: the core fields sit in the same component.
        assert schema["additionalProperties"] is True


def test_accrual_units_are_the_ones_rgw_usage_bills() -> None:
    schema = CephS3ComponentSchema.model_json_schema()
    assert sorted(schema["properties"]["accrual_unit"]["enum"]) == sorted(ACCRUAL_UNITS)
    with pytest.raises(ValidationError):
        CephS3ComponentSchema(accrual_unit="week")


def test_the_storage_rule_applies_to_the_storage_component_only() -> None:
    rule = _storage_rule()
    assert rule["if"] == {
        "properties": {"backend_name": {"const": "storage"}},
        "required": ["backend_name"],
    }


@pytest.mark.parametrize(
    ("factor", "accepted"),
    [
        (0.5, False),
        (1, False),
        (1.000001, True),
        (1_000_000_000_000, True),
        (1_099_511_627_776, True),
        (2**60, True),
        (2**60 * 2, False),
    ],
)
def test_the_storage_rule_and_the_backend_agree_on_the_range(factor, accepted) -> None:
    bounds = _storage_rule()["then"]["properties"]["unit_factor_reporting"]
    by_schema = bounds["exclusiveMinimum"] < factor <= bounds["maximum"]
    components = {
        "storage": {
            "backend_name": "storage",
            "unit_factor": 1_073_741_824,
            "unit_factor_reporting": factor,
        }
    }
    try:
        access.validate_components(components)
        by_backend = True
    except ValueError:
        by_backend = False
    assert by_schema is by_backend is accepted
