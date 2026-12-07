"""Backend settings schema for the ``gitlab-pipeline`` backend.

Every string described as a *template* is a Jinja2 template rendered in a
sandbox against the order's context (see the plugin README for the context).
"""

from __future__ import annotations

import re
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from waldur_site_agent.common.plugin_schemas import (
    SECRET,
    SENSITIVE,
    CommonBackendSettingsSchema,
    NonEmptyStr,
)

# Variables the plugin always sets on a pipeline; offering templates may not override them.
BUILTIN_VARIABLES = frozenset(
    {
        "WALDUR_OPERATION",
        "WALDUR_RESOURCE_UUID",
        "WALDUR_RESOURCE_ID",
        "WALDUR_REQUEST",
        "WALDUR_CONCURRENCY_KEY",
    }
)

Operation = Literal["create", "update", "terminate"]


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)


class ParamSpec(_Strict):
    """A named value computed from the order; other templates use it as ``params.<name>``."""

    value: NonEmptyStr = Field(..., description="Template for the value")
    type: Literal["str", "int", "bool", "json"] = Field(
        default="str", description="Type the rendered text is converted to"
    )
    required: bool = Field(
        default=False,
        description="Reject the order when the value is missing or empty; otherwise it is null",
    )
    frozen: bool = Field(
        default=False,
        description=(
            "Compute once at creation and store on the resource; later orders reuse the stored "
            "value, so renaming the resource or its customer cannot retarget the infrastructure"
        ),
    )
    pattern: str | None = Field(
        default=None, description="Regular expression the value must match in full"
    )
    reserved: list[str] = Field(
        default_factory=list, description="Values that are refused (compared case-insensitively)"
    )
    allow_decrease: bool = Field(
        default=True,
        description=(
            "For an int: whether an update may lower the value. The value before the update "
            "is computed from the resource, so a param read only from `order` is not checked"
        ),
    )

    @field_validator("pattern")
    @classmethod
    def _pattern_compiles(cls, value: str | None) -> str | None:
        if value is not None:
            re.compile(value)
        return value


class OperationSpec(_Strict):
    """How one Waldur operation is run as a pipeline."""

    variables: dict[str, str] = Field(
        default_factory=dict,
        description="Pipeline variables; each value is a template",
        json_schema_extra=SENSITIVE,
    )
    play_jobs: list[str] = Field(
        default_factory=list,
        description="Manual jobs the plugin plays when the pipeline waits for them",
        json_schema_extra=SENSITIVE,
    )

    @field_validator("variables")
    @classmethod
    def _no_builtin_override(cls, value: dict[str, str]) -> dict[str, str]:
        clash = BUILTIN_VARIABLES.intersection(value)
        if clash:
            msg = f"variables {sorted(clash)} are set by the plugin and cannot be configured"
            raise ValueError(msg)
        return value


class EndpointSpec(_Strict):
    """An access endpoint shown on the Waldur resource, rendered from the pipeline outputs."""

    name: NonEmptyStr = Field(..., description="Template for the endpoint name")
    url: NonEmptyStr = Field(
        ..., description="Template for the endpoint URL", json_schema_extra=SENSITIVE
    )


class OutputsSpec(_Strict):
    """Results a pipeline job publishes as an artifact, written back to the Waldur resource."""

    job: NonEmptyStr = Field(..., description="Name of the job in the triggered pipeline")
    artifact_path: NonEmptyStr = Field(
        ...,
        description="Path of the file inside the job's artifacts",
        json_schema_extra=SENSITIVE,
    )
    format: Literal["json", "dotenv"] = Field(default="json", description="Format of the file")
    endpoints: list[EndpointSpec] = Field(
        default_factory=list, description="Access endpoints rendered from ``outputs``"
    )


class GitLabPipelineBackendSettingsSchema(CommonBackendSettingsSchema):
    """Settings for the ``gitlab-pipeline`` backend."""

    gitlab_url: NonEmptyStr = Field(
        ..., description="GitLab base URL, e.g. https://gitlab.example.com",
        json_schema_extra=SENSITIVE,
    )
    gitlab_token: NonEmptyStr = Field(
        ...,
        description=(
            "Access token with api scope and a role that may run pipelines on ref (on a "
            "protected branch: push or merge to it) and set pipeline variables"
        ),
        json_schema_extra=SECRET,
    )
    gitlab_token_type: Literal["private", "oauth"] = Field(
        default="private",
        description="'private' sends PRIVATE-TOKEN, 'oauth' sends Authorization: Bearer",
    )
    project: NonEmptyStr = Field(
        ..., description="Project path (group/name) or numeric ID", json_schema_extra=SENSITIVE
    )
    ref: NonEmptyStr = Field(
        default="main", description="Branch or tag pipelines run on", json_schema_extra=SENSITIVE
    )
    verify_tls: bool = Field(
        default=True, description="Verify GitLab's TLS certificate", json_schema_extra=SENSITIVE
    )
    request_timeout: float = Field(default=30, gt=0, description="HTTP timeout in seconds")
    pipeline_timeout_minutes: int = Field(
        default=240,
        gt=0,
        description="An order whose pipeline has not finished after this long is erred",
    )
    cancel_on_timeout: bool = Field(
        default=False,
        description=(
            "Cancel a running pipeline that timed out. A pipeline that waits for a manual job "
            "is always cancelled, since nothing is running"
        ),
    )
    resource_id: NonEmptyStr = Field(
        default="{{ resource.slug }}",
        description="Template for the resource's backend ID; computed once, at creation",
        json_schema_extra=SENSITIVE,
    )
    resource_id_pattern: str = Field(
        default=r"[A-Za-z0-9][A-Za-z0-9_./-]*",
        description="Regular expression the backend ID must match in full",
    )
    params: dict[str, ParamSpec] = Field(
        default_factory=dict,
        description="Named values computed from the order, in order of declaration",
        json_schema_extra=SENSITIVE,
    )
    concurrency_key: str | None = Field(
        default=None,
        description=(
            "Template; at most one pipeline per key runs at a time and later orders wait. "
            "Unset: pipelines run concurrently"
        ),
    )
    common_variables: dict[str, str] = Field(
        default_factory=dict,
        description="Variables set on every pipeline (templates); operations override them",
        json_schema_extra=SENSITIVE,
    )
    context_variable: str | None = Field(
        default="WALDUR_CONTEXT",
        description="Variable holding the whole order context as JSON; null to leave it out",
        json_schema_extra=SENSITIVE,
    )
    operations: dict[Operation, OperationSpec] = Field(
        ...,
        description="Pipeline per Waldur operation; 'create' is required",
        json_schema_extra=SENSITIVE,
    )
    outputs: OutputsSpec | None = Field(
        default=None,
        description="Read results from a job artifact when a create or update pipeline succeeds",
    )

    @field_validator("common_variables")
    @classmethod
    def _no_builtin_override(cls, value: dict[str, str]) -> dict[str, str]:
        clash = BUILTIN_VARIABLES.intersection(value)
        if clash:
            msg = f"variables {sorted(clash)} are set by the plugin and cannot be configured"
            raise ValueError(msg)
        return value

    @field_validator("resource_id_pattern")
    @classmethod
    def _pattern_compiles(cls, value: str) -> str:
        re.compile(value)
        return value

    @model_validator(mode="after")
    def _create_is_configured(self) -> GitLabPipelineBackendSettingsSchema:
        if "create" not in self.operations:
            msg = "operations.create is required"
            raise ValueError(msg)
        if self.context_variable in BUILTIN_VARIABLES:
            msg = f"context_variable cannot be {self.context_variable}, the plugin sets it"
            raise ValueError(msg)
        return self
