"""The common schema reports a key count that provisioning would not use."""

import pytest
from pydantic import ValidationError

from waldur_site_agent.common.plugin_schemas import CommonBackendSettingsSchema


@pytest.mark.parametrize("count", [0, "3", 1.5, True])
def test_a_count_provisioning_ignores_is_reported_at_load(count):
    with pytest.raises(ValidationError, match="api_keys_per_resource"):
        CommonBackendSettingsSchema(api_keys_per_resource=count)


@pytest.mark.parametrize("count", [None, 1, 3])
def test_a_usable_count_is_accepted(count):
    assert CommonBackendSettingsSchema(api_keys_per_resource=count).api_keys_per_resource == count
