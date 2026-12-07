"""Settings validation and the template helpers."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from waldur_site_agent_gitlab_pipeline.backend import GitLabPipelineBackend
from waldur_site_agent_gitlab_pipeline.schemas import GitLabPipelineBackendSettingsSchema

from .conftest import offering_settings


def test_the_offering_settings_are_valid():
    GitLabPipelineBackendSettingsSchema.model_validate(offering_settings())


def test_a_create_pipeline_is_required():
    with pytest.raises(ValidationError, match="operations.create is required"):
        GitLabPipelineBackendSettingsSchema.model_validate(
            offering_settings(operations={"terminate": {}})
        )


def test_builtin_variables_cannot_be_configured():
    with pytest.raises(ValidationError, match="WALDUR_RESOURCE_ID"):
        GitLabPipelineBackendSettingsSchema.model_validate(
            offering_settings(common_variables={"WALDUR_RESOURCE_ID": "x"})
        )


def test_unknown_settings_are_refused():
    with pytest.raises(ValidationError, match="trigger_token"):
        GitLabPipelineBackendSettingsSchema.model_validate(offering_settings(trigger_token="x"))


def test_the_token_does_not_appear_in_validation_errors():
    with pytest.raises(ValidationError) as error:
        GitLabPipelineBackendSettingsSchema.model_validate(
            offering_settings(gitlab_token="glpat-secret", ref="")
        )
    assert "glpat-secret" not in str(error.value)


def test_the_token_is_marked_secret_in_the_schema():
    schema = GitLabPipelineBackendSettingsSchema.model_json_schema()
    assert schema["properties"]["gitlab_token"]["secret"] is True


def test_a_broken_template_fails_when_the_agent_starts():
    settings = offering_settings(resource_id="{{ params.client_id ")
    with pytest.raises(ValueError, match="resource_id: invalid template"):
        GitLabPipelineBackend(settings, {})


def test_templates_run_in_a_sandbox(make_backend, gitlab):
    from waldur_site_agent_gitlab_pipeline.backend import InvalidOrderError

    from .conftest import make_resource

    backend = make_backend(
        common_variables={"X": "{{ resource.__class__.__mro__[1].__subclasses__() }}"}
    )
    with pytest.raises(InvalidOrderError):
        backend.create_resource_with_id(make_resource(), "")
    assert gitlab.created == []
