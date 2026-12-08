"""Backend settings schemas for the ``gitlab-pipeline`` and ``gitlab-merge-request`` backends.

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

    job: NonEmptyStr = Field(
        ...,
        description=(
            "Name of the job: in the triggered pipeline, or for merge requests in the "
            "deployment pipeline"
        ),
    )
    artifact_path: NonEmptyStr = Field(
        ...,
        description=(
            "Template for the path of the file inside the job's artifacts, such as "
            "outputs/{{ resource_id }}.json when one job publishes every resource's results"
        ),
        json_schema_extra=SENSITIVE,
    )
    format: Literal["json", "dotenv"] = Field(default="json", description="Format of the file")
    endpoints: list[EndpointSpec] = Field(
        default_factory=list, description="Access endpoints rendered from ``outputs``"
    )


class GitLabBackendSettingsBase(CommonBackendSettingsSchema):
    """Settings both GitLab backends share: the project, the backend ID, params, results."""

    gitlab_url: NonEmptyStr = Field(
        ..., description="GitLab base URL, e.g. https://gitlab.example.com",
        json_schema_extra=SENSITIVE,
    )
    gitlab_token: NonEmptyStr = Field(
        ...,
        description=(
            "Access token with api scope; the role it needs depends on the backend "
            "(see the plugin README)"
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
    verify_tls: bool = Field(
        default=True, description="Verify GitLab's TLS certificate", json_schema_extra=SENSITIVE
    )
    request_timeout: float = Field(default=30, gt=0, description="HTTP timeout in seconds")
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
    outputs: OutputsSpec | None = Field(
        default=None,
        description="Read results from a job artifact when a create or update succeeds",
    )

    @field_validator("resource_id_pattern")
    @classmethod
    def _pattern_compiles(cls, value: str) -> str:
        re.compile(value)
        return value


class GitLabPipelineBackendSettingsSchema(GitLabBackendSettingsBase):
    """Settings for the ``gitlab-pipeline`` backend."""

    gitlab_token: NonEmptyStr = Field(
        ...,
        description=(
            "Access token with api scope and a role that may run pipelines on ref (on a "
            "protected branch: push or merge to it) and set pipeline variables"
        ),
        json_schema_extra=SECRET,
    )
    ref: NonEmptyStr = Field(
        default="main", description="Branch or tag pipelines run on", json_schema_extra=SENSITIVE
    )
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

    @field_validator("common_variables")
    @classmethod
    def _no_builtin_override(cls, value: dict[str, str]) -> dict[str, str]:
        clash = BUILTIN_VARIABLES.intersection(value)
        if clash:
            msg = f"variables {sorted(clash)} are set by the plugin and cannot be configured"
            raise ValueError(msg)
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


class FileSpec(_Strict):
    """A file of the resource in the repository, written on create and update."""

    path: NonEmptyStr = Field(
        ...,
        description="Template for the path in the repository; must be under path_prefix",
        json_schema_extra=SENSITIVE,
    )
    content: str = Field(
        ..., description="Template for the whole content of the file", json_schema_extra=SENSITIVE
    )


class MergeRequestSpec(_Strict):
    """The merge request one Waldur operation opens."""

    title: NonEmptyStr = Field(..., description="Template for the merge request title")
    description: str = Field(default="", description="Template for the merge request description")
    labels: list[str] = Field(default_factory=list, description="Labels set on the merge request")
    commit_message: str | None = Field(
        default=None, description="Template for the commit message; the title when unset"
    )


class GitLabMergeRequestBackendSettingsSchema(GitLabBackendSettingsBase):
    """Settings for the ``gitlab-merge-request`` backend."""

    gitlab_token: NonEmptyStr = Field(
        ...,
        description=(
            "Access token with api scope and a role that may push branches and open merge "
            "requests (Developer); starting deployment pipelines on retry needs more"
        ),
        json_schema_extra=SECRET,
    )
    target_branch: NonEmptyStr = Field(
        default="main",
        description="Branch merge requests target and the deployment pipeline runs on",
        json_schema_extra=SENSITIVE,
    )
    branch_prefix: NonEmptyStr = Field(
        default="waldur/",
        description="Branches are named <prefix><resource UUID>/<order UUID>",
        json_schema_extra=SENSITIVE,
    )
    path_prefix: NonEmptyStr = Field(
        ...,
        description=(
            "Directory every rendered file path must be under, e.g. clusters/; "
            "the agent never writes outside it"
        ),
        json_schema_extra=SENSITIVE,
    )
    files: list[FileSpec] = Field(
        ...,
        min_length=1,
        description=(
            "The resource's own files: written on create and update, deleted on terminate. "
            "Build their paths from the backend ID or frozen params, so they do not move"
        ),
        json_schema_extra=SENSITIVE,
    )
    operations: dict[Operation, MergeRequestSpec] = Field(
        ...,
        description="Merge request per Waldur operation; 'create' is required",
        json_schema_extra=SENSITIVE,
    )
    merge_timeout_minutes: int | None = Field(
        default=None,
        gt=0,
        description=(
            "Close a merge request still open after this long and err its order; a retry "
            "restarts the clock. Unset: wait"
        ),
    )
    deployment_timeout_minutes: int = Field(
        default=240,
        gt=0,
        description=(
            "Err an order when no deployment pipeline containing the change has succeeded "
            "this long after the merge, the retry or the start of the pipeline it waits for"
        ),
    )
    start_deployment_on_retry: bool = Field(
        default=False,
        description=(
            "When an order whose deployment failed is retried, start a pipeline on "
            "target_branch instead of waiting for the next one (the token must be allowed to)"
        ),
    )

    @field_validator("path_prefix")
    @classmethod
    def _relative_directory(cls, value: str) -> str:
        directory = value.removesuffix("/")
        if (
            not directory
            or directory.startswith("/")
            or any(part in ("", ".", "..") for part in directory.split("/"))
            or any(ord(char) < 32 or char in "\x7f\x85\u2028\u2029\\" for char in directory)  # noqa: PLR2004
        ):
            msg = "path_prefix must be a plain relative directory, such as clusters/"
            raise ValueError(msg)
        return directory + "/"

    @field_validator("branch_prefix")
    @classmethod
    def _valid_branch_prefix(cls, value: str) -> str:
        # Checked as part of a branch the agent makes, as git check-ref-format does.
        branch = f"{value}00000000-0000-0000-0000-000000000000/0"
        if (
            value.startswith(("/", "-"))
            or any(text in branch for text in ("..", "//", "@{", "/."))
            or any(ord(char) < 33 or char in "\x7f~^:?*[\\" for char in branch)  # noqa: PLR2004
            or any(part.startswith(".") or part.endswith(".lock") for part in branch.split("/"))
        ):
            msg = "branch_prefix is not a valid git branch name prefix"
            raise ValueError(msg)
        return value

    @model_validator(mode="after")
    def _create_is_configured(self) -> GitLabMergeRequestBackendSettingsSchema:
        if "create" not in self.operations:
            msg = "operations.create is required"
            raise ValueError(msg)
        return self
