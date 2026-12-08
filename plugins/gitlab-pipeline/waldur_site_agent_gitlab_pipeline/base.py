"""What both GitLab backends share: the order's context, params, checks and results.

A subclass decides what an order does in GitLab (``_start``) and how its pending
ID is followed (``check_pending_order``); everything an offering checks before
anything runs, and how a finished order's results reach Waldur, is here.
"""

from __future__ import annotations

import json
import logging
import re
import time
from datetime import datetime, timedelta, timezone
from typing import Any, ClassVar

from waldur_api_client.api.marketplace_provider_resources import (
    marketplace_provider_resources_list,
    marketplace_provider_resources_retrieve,
    marketplace_provider_resources_set_backend_metadata,
    marketplace_provider_resources_set_endpoints,
)
from waldur_api_client.client import AuthenticatedClient
from waldur_api_client.models.order_details import OrderDetails
from waldur_api_client.models.request_types import RequestTypes
from waldur_api_client.models.resource import Resource as WaldurResource
from waldur_api_client.models.resource_backend_metadata_request import (
    ResourceBackendMetadataRequest,
)
from waldur_api_client.models.resource_backend_metadata_request_backend_metadata import (
    ResourceBackendMetadataRequestBackendMetadata,
)
from waldur_api_client.models.resource_endpoint_request import ResourceEndpointRequest
from waldur_api_client.models.resource_endpoints_request import ResourceEndpointsRequest
from waldur_api_client.models.resource_state import ResourceState
from waldur_api_client.types import Unset
from waldur_site_agent.backend.backends import (
    AddedUsers,
    BaseBackend,
    PendingOrderDecision,
    RemovedUsers,
)
from waldur_site_agent.backend.exceptions import (
    BackendError,
    BackendNotReadyError,
    OrderRejectedError,
)
from waldur_site_agent.backend.structures import BackendResourceInfo

from waldur_site_agent_gitlab_pipeline.client import GitLabClient
from waldur_site_agent_gitlab_pipeline.schemas import GitLabBackendSettingsBase, ParamSpec
from waldur_site_agent_gitlab_pipeline.templating import Renderer, TemplateRenderError

logger = logging.getLogger(__name__)

# Job statuses of work that is queued or under way; "created" jobs wait for a stage
# or a manual job, so they count only when nothing ahead of them still runs.
RUNNING_JOB_STATUSES = frozenset(
    {"pending", "preparing", "waiting_for_resource", "waiting_for_callback", "running", "scheduled"}
)
_TRUE = frozenset({"true", "1", "yes", "on"})
_FALSE = frozenset({"false", "0", "no", "off"})


class InvalidOrderError(BackendError):
    """The order's data does not satisfy the offering's rules; the message says why."""


class GitLabBackendBase(BaseBackend):
    """Order handling shared by the GitLab backends."""

    supports_async_orders = True
    failed_pending_order_prefix = "failed:"
    supports_cycle_preflight = True
    handles_update_orders = True

    settings_schema: ClassVar[type[GitLabBackendSettingsBase]] = GitLabBackendSettingsBase
    settings: Any

    def __init__(self, backend_settings: dict, backend_components: dict[str, dict]) -> None:
        """Validate the settings, compile every template and create the GitLab client."""
        super().__init__(backend_settings, backend_components)
        self.settings = self.settings_schema.model_validate(backend_settings)
        self.gitlab = GitLabClient(
            self.settings.gitlab_url,
            self.settings.gitlab_token,
            self.settings.project,
            auth_scheme=self.settings.gitlab_token_type,
            verify_tls=self.settings.verify_tls,
            timeout=self.settings.request_timeout,
        )
        self._renderer = Renderer()
        self._resource_id_pattern = re.compile(self.settings.resource_id_pattern)
        for where, source in self._templates():
            self._renderer.check(source, where)
        self._sleep = time.sleep

    def _templates(self) -> list[tuple[str, str]]:
        """Every template of the settings, with where it is, to compile at start-up."""
        s = self.settings
        templates: list[tuple[str, str]] = [("resource_id", s.resource_id)]
        templates += [(f"params.{name}", spec.value) for name, spec in s.params.items()]
        if s.outputs:
            templates.append(("outputs.artifact_path", s.outputs.artifact_path))
            for index, endpoint in enumerate(s.outputs.endpoints):
                templates.append((f"outputs.endpoints[{index}].name", endpoint.name))
                templates.append((f"outputs.endpoints[{index}].url", endpoint.url))
        return templates

    # ------------------------------------------------------------------
    # What a subclass does with an order
    # ------------------------------------------------------------------

    def _check_operation(self, operation: str, context: dict[str, Any]) -> None:
        """Render what the operation would send, raising InvalidOrderError on a problem."""
        del operation, context

    def _start(
        self, operation: str, context: dict[str, Any], order: OrderDetails | None
    ) -> tuple[str | None, dict[str, Any]]:
        """Run the operation in GitLab.

        Returns the pending order ID (None when nothing needed doing, so the order is
        done) and metadata to record on the resource.
        """
        raise NotImplementedError

    def _finished_pipeline(self, order_backend_id: str) -> tuple[str | None, dict | None]:
        """The operation and the pipeline whose results a done order records."""
        raise NotImplementedError

    def _identity_metadata(self) -> dict[str, Any]:
        """What to record on a new resource about where it lives in GitLab."""
        return {"gitlab_project": self.settings.project}

    def _result_metadata(self, operation: str | None, pipeline: dict) -> dict[str, Any]:
        """What to record on the resource about the finished pipeline."""
        del operation, pipeline
        return {}

    # ------------------------------------------------------------------
    # Order context
    # ------------------------------------------------------------------

    def _context(
        self,
        waldur_resource: WaldurResource,
        operation: str,
        order: OrderDetails | None = None,
    ) -> dict[str, Any]:
        """Data the templates see. For an update, ``resource`` is the resource as updated."""
        resource = resource_dict(waldur_resource)
        previous = None
        order_dict: dict[str, Any] = {}
        if order is not None:
            order_dict = order.to_dict()
        if operation == "update" and order is not None:
            previous = resource
            resource = dict(resource)
            new_limits = order_dict.get("limits") or {}
            if new_limits:
                resource["limits"] = new_limits
            new_options = (order_dict.get("attributes") or {}).get("new_options") or {}
            if isinstance(new_options, dict) and new_options:
                resource["options"] = {**(resource.get("options") or {}), **new_options}
            for field in ("plan_uuid", "plan_name"):
                if order_dict.get(field):
                    resource[field] = order_dict[field]
        return {
            "operation": operation,
            "resource": resource,
            "previous": previous,
            "order": order_dict,
            "params": {},
            "resource_id": resource.get("backend_id") or "",
        }

    def _compute_params(
        self, context: dict[str, Any], stored: dict[str, Any]
    ) -> dict[str, Any]:
        """Evaluate the params in order; a frozen one comes from ``stored`` when it is there."""
        params: dict[str, Any] = {}
        context["params"] = params
        for name, spec in self.settings.params.items():
            if spec.frozen and name in stored:
                value = stored[name]
            else:
                value = self._param_value(name, spec, context)
            self._validate_param(name, spec, value)
            params[name] = value
        return params

    def _param_value(self, name: str, spec: ParamSpec, context: dict[str, Any]) -> Any:  # noqa: ANN401
        try:
            text = self._renderer.render(spec.value, context, f"params.{name}").strip()
        except TemplateRenderError as e:
            if not e.missing:
                raise InvalidOrderError(str(e)) from e
            text = ""
        if text in ("", "None"):
            if spec.required:
                msg = f"{name} is required but the order does not provide it"
                raise InvalidOrderError(msg)
            return None
        try:
            return convert(text, spec.type)
        except ValueError as e:
            msg = f"{name} must be of type {spec.type}, got {text!r}"
            raise InvalidOrderError(msg) from e

    @staticmethod
    def _validate_param(name: str, spec: ParamSpec, value: Any) -> None:  # noqa: ANN401
        if value is None:
            return
        text = value if isinstance(value, str) else json.dumps(value)
        if spec.pattern and not re.fullmatch(spec.pattern, text):
            msg = f"{name} {text!r} does not match {spec.pattern}"
            raise InvalidOrderError(msg)
        if text.lower() in {reserved.lower() for reserved in spec.reserved}:
            msg = f"{name} {text!r} is reserved and cannot be used"
            raise InvalidOrderError(msg)

    def _previous_params(self, context: dict[str, Any], stored: dict[str, Any]) -> dict[str, Any]:
        """The params of the resource as it was before the order, to measure decreases from.

        No order led to that state, so ``order`` is empty: a param read only from the
        order has no earlier value, and neither has one that cannot be computed. Such
        params are None and are not compared.
        """
        params: dict[str, Any] = {}
        previous_context = dict(context, resource=context["previous"], order={}, params=params)
        for name, spec in self.settings.params.items():
            if spec.frozen and name in stored:
                params[name] = stored[name]
                continue
            try:
                params[name] = self._param_value(name, spec, previous_context)
            except InvalidOrderError:
                params[name] = None
        return params

    def _check_decreases(self, new: dict[str, Any], old: dict[str, Any]) -> None:
        for name, spec in self.settings.params.items():
            if spec.allow_decrease or spec.type != "int":
                continue
            before, after = old.get(name), new.get(name)
            if isinstance(before, int) and isinstance(after, int) and after < before:
                msg = f"{name} cannot be decreased (from {before} to {after})"
                raise InvalidOrderError(msg)

    def _resource_id(self, waldur_resource: WaldurResource, context: dict[str, Any]) -> str:
        """The backend ID: the one the resource has, or the template's value for a new one."""
        existing = as_str(waldur_resource.backend_id)
        if existing:
            context["resource_id"] = existing
            return existing
        try:
            resource_id = self._renderer.render(
                self.settings.resource_id, context, "resource_id"
            ).strip()
        except TemplateRenderError as e:
            raise InvalidOrderError(str(e)) from e
        if not self._resource_id_pattern.fullmatch(resource_id):
            msg = (
                f"backend ID {resource_id!r} does not match "
                f"{self.settings.resource_id_pattern}"
            )
            raise InvalidOrderError(msg)
        context["resource_id"] = resource_id
        return resource_id

    def _prepare(
        self,
        waldur_resource: WaldurResource,
        operation: str,
        order: OrderDetails | None = None,
    ) -> dict[str, Any]:
        """Build the context with params and backend ID, applying every check of the offering."""
        stored = frozen_params(waldur_resource)
        context = self._context(waldur_resource, operation, order)
        params = self._compute_params(context, stored)
        if operation == "update" and context["previous"] is not None:
            self._check_decreases(params, self._previous_params(context, stored))
        self._resource_id(waldur_resource, context)
        return context

    def _render(self, source: str, context: dict[str, Any], where: str) -> str:
        try:
            return self._renderer.render(source, context, where)
        except TemplateRenderError as e:
            raise InvalidOrderError(str(e)) from e

    def _failure_message(self, pipeline: dict) -> str:
        message = f"Pipeline {pipeline['web_url']} {pipeline['status']}"
        details = self._failed_jobs(pipeline, with_urls=True)
        if details:
            message += "; failed: " + ", ".join(details)
        return message

    def _failed_jobs(self, pipeline: dict, *, with_urls: bool = False) -> list[str]:
        """``stage/name`` of the failed jobs and trigger jobs, with downstream URLs if asked."""
        details = []
        try:
            details += [
                f"{job['stage']}/{job['name']}"
                for job in self.gitlab.list_jobs(pipeline["id"])
                if job["status"] == "failed" and not job.get("allow_failure")
            ]
            for bridge in self.gitlab.list_bridges(pipeline["id"]):
                if bridge["status"] != "failed":
                    continue
                downstream = bridge.get("downstream_pipeline") or {}
                where = (
                    f" ({downstream['web_url']})" if with_urls and downstream.get("web_url") else ""
                )
                details.append(f"{bridge['stage']}/{bridge['name']}{where}")
        except Exception:
            logger.exception("Unable to list the failed jobs of pipeline %s", pipeline["id"])
        return details

    # ------------------------------------------------------------------
    # Orders
    # ------------------------------------------------------------------

    def evaluate_pending_order(
        self, order: OrderDetails, waldur_rest_client: AuthenticatedClient
    ) -> PendingOrderDecision:
        """Reject, with the reason, an order that could not or must not run."""
        if order.type_ == RequestTypes.TERMINATE:
            return PendingOrderDecision.ACCEPT
        waldur_resource = marketplace_provider_resources_retrieve.sync(
            uuid=order.marketplace_resource_uuid.hex, client=waldur_rest_client
        )
        operation = "update" if order.type_ == RequestTypes.UPDATE else "create"
        if operation not in self.settings.operations:
            msg = "this offering does not apply changes to existing resources"
            raise OrderRejectedError(msg)
        try:
            context = self._prepare(waldur_resource, operation, order)
            self._check_operation(operation, context)
            if operation == "create":
                self._check_unique(waldur_resource, context["resource_id"], waldur_rest_client)
        except InvalidOrderError as e:
            raise OrderRejectedError(str(e)) from e
        return PendingOrderDecision.ACCEPT

    @staticmethod
    def _check_unique(
        waldur_resource: WaldurResource,
        resource_id: str,
        waldur_rest_client: AuthenticatedClient,
    ) -> None:
        """Refuse a backend ID that another live resource of the offering has."""
        others = marketplace_provider_resources_list.sync_all(
            client=waldur_rest_client,
            offering_uuid=[waldur_resource.offering_uuid],
            backend_id=resource_id,
        )
        for other in others:
            if other.uuid == waldur_resource.uuid or other.state == ResourceState.TERMINATED:
                continue
            # The other resource may be another customer's: do not name it.
            msg = (
                f"backend ID {resource_id!r} is already used by another resource of "
                "this offering; pipelines would act on that resource's infrastructure"
            )
            raise InvalidOrderError(msg)

    def create_resource_with_id(
        self,
        waldur_resource: WaldurResource,
        resource_backend_id: str,
        user_context: dict | None = None,
    ) -> BackendResourceInfo:
        """Run the create operation.

        The ID the processor generated is not used: the offering's ``resource_id``
        template decides it, and a resource that already has one keeps it.
        """
        del resource_backend_id, user_context
        order = resource_order(waldur_resource, "create")
        context = self._prepare(waldur_resource, "create", order)
        if not as_str(waldur_resource.backend_id) and self.waldur_rest_client is not None:
            # Checked again here: two orders for one backend ID can both pass the
            # check while pending, before either resource has the ID.
            self._check_unique(waldur_resource, context["resource_id"], self.waldur_rest_client)
        frozen = {
            name: context["params"][name]
            for name, spec in self.settings.params.items()
            if spec.frozen
        }
        metadata = {
            **(resource_dict(waldur_resource).get("backend_metadata") or {}),
            **self._identity_metadata(),
            "frozen_params": frozen,
        }
        if frozen != frozen_params(waldur_resource):
            # Stored before anything runs: updates and terminations act on what
            # these values name, so nothing may run without them on record.
            self._set_metadata(waldur_resource, metadata)
        pending_id, extra = self._start("create", context, order)
        metadata.update(extra)
        return BackendResourceInfo(
            backend_id=context["resource_id"],
            pending_order_id=pending_id or "",
            backend_metadata=metadata,
        )

    def _set_metadata(self, waldur_resource: WaldurResource, metadata: dict[str, Any]) -> None:
        if self.waldur_rest_client is None:
            logger.warning("No Waldur client: the frozen params are recorded after the start")
            return
        marketplace_provider_resources_set_backend_metadata.sync(
            uuid=waldur_resource.uuid.hex,
            client=self.waldur_rest_client,
            body=ResourceBackendMetadataRequest(
                backend_metadata=ResourceBackendMetadataRequestBackendMetadata.from_dict(metadata)
            ),
        )

    def update_resource(self, waldur_resource: WaldurResource, order: OrderDetails) -> str | None:
        """Run the update operation with the resource as the order leaves it."""
        if "update" not in self.settings.operations:
            msg = "this offering does not apply changes to existing resources"
            raise InvalidOrderError(msg)
        context = self._prepare(waldur_resource, "update", order)
        pending_id, _ = self._start("update", context, order)
        return pending_id

    def delete_resource(self, waldur_resource: WaldurResource, **kwargs: str) -> str | None:
        """Run the terminate operation; nothing to do for a resource never created."""
        del kwargs
        if not as_str(waldur_resource.backend_id):
            logger.info("Resource %s has no backend ID, nothing to remove", waldur_resource.name)
            return None
        if "terminate" not in self.settings.operations:
            logger.warning(
                "No terminate operation is configured: the infrastructure of %s (%s) stays",
                waldur_resource.name,
                waldur_resource.backend_id,
            )
            return None
        order = resource_order(waldur_resource, "terminate")
        context = self._prepare(waldur_resource, "terminate", order)
        pending_id, _ = self._start("terminate", context, order)
        return pending_id

    def on_async_order_done(
        self,
        order: OrderDetails,
        waldur_resource: WaldurResource,
        waldur_rest_client: AuthenticatedClient,
    ) -> None:
        """Record the finished pipeline, and the outputs it published, on the resource."""
        try:
            self._record_result(order, waldur_resource, waldur_rest_client)
        except Exception:
            # The pipeline succeeded; a failure to report its results must not err the order.
            logger.exception(
                "Unable to record the results of order %s on resource %s",
                order.uuid,
                waldur_resource.name,
            )
    def _record_result(
        self,
        order: OrderDetails,
        waldur_resource: WaldurResource,
        waldur_rest_client: AuthenticatedClient,
    ) -> None:
        operation, pipeline = self._finished_pipeline(as_str(order.backend_id))
        metadata = resource_dict(waldur_resource).get("backend_metadata") or {}
        endpoints: list[dict[str, str]] = []
        if pipeline is not None:
            metadata.update(self._result_metadata(operation, pipeline))
            if self.settings.outputs is not None:
                context = self._result_context(waldur_resource, operation, order)
                try:
                    outputs = self._read_outputs(pipeline["id"], context)
                except Exception as e:
                    logger.warning("No outputs from pipeline %s: %s", pipeline.get("web_url"), e)
                else:
                    metadata["outputs"] = outputs
                    context["outputs"] = outputs
                    endpoints = self._render_endpoints(context)
        marketplace_provider_resources_set_backend_metadata.sync(
            uuid=waldur_resource.uuid.hex,
            client=waldur_rest_client,
            body=ResourceBackendMetadataRequest(
                backend_metadata=ResourceBackendMetadataRequestBackendMetadata.from_dict(metadata)
            ),
        )
        if endpoints:
            marketplace_provider_resources_set_endpoints.sync(
                uuid=waldur_resource.uuid.hex,
                client=waldur_rest_client,
                body=ResourceEndpointsRequest(
                    endpoints=[ResourceEndpointRequest(**endpoint) for endpoint in endpoints]
                ),
            )

    def _result_context(
        self, waldur_resource: WaldurResource, operation: str | None, order: OrderDetails
    ) -> dict[str, Any]:
        """The context the operation ran with.

        For an update, the resource as the order leaves it (Waldur applies the order
        after this).
        """
        operation = operation if operation in ("create", "update") else "create"
        try:
            return self._prepare(waldur_resource, operation, order)
        except InvalidOrderError as e:
            logger.warning("Results read with the stored params only: %s", e)
            context = self._context(waldur_resource, operation, order)
            context["params"] = frozen_params(waldur_resource)
            return context

    def _read_outputs(self, pipeline_id: int, context: dict[str, Any]) -> dict[str, Any]:
        spec = self.settings.outputs
        assert spec is not None  # noqa: S101  checked by the caller
        path = self._render(spec.artifact_path, context, "outputs.artifact_path").strip()
        jobs = [job for job in self.gitlab.list_jobs(pipeline_id) if job["name"] == spec.job]
        if not jobs:
            msg = f"job {spec.job} is not in the pipeline"
            raise BackendError(msg)
        raw = self.gitlab.get_job_artifact(jobs[0]["id"], path).decode()
        if spec.format == "dotenv":
            return parse_dotenv(raw)
        data = json.loads(raw)
        if not isinstance(data, dict):
            msg = f"{path} holds {type(data).__name__}, not a JSON object"
            raise BackendError(msg)
        return data

    def _render_endpoints(self, context: dict[str, Any]) -> list[dict[str, str]]:
        spec = self.settings.outputs
        assert spec is not None  # noqa: S101  checked by the caller
        endpoints = []
        for index, endpoint in enumerate(spec.endpoints):
            try:
                name = self._renderer.render(endpoint.name, context, f"endpoints[{index}].name")
                url = self._renderer.render(endpoint.url, context, f"endpoints[{index}].url")
            except TemplateRenderError as e:
                logger.warning("Endpoint %s left out: %s", index, e)
                continue
            if name.strip() and url.strip():
                endpoints.append({"name": name.strip(), "url": url.strip()})
        return endpoints

    # ------------------------------------------------------------------
    # BaseBackend interface: what a pipeline-driven backend does not have
    # ------------------------------------------------------------------

    def ping(self, raise_exception: bool = False) -> bool:
        """Check that the project is reachable with the token."""
        try:
            self.gitlab.get_project()
        except Exception as e:
            if raise_exception:
                msg = f"GitLab project {self.settings.project} not reachable: {e}"
                raise BackendError(msg) from e
            logger.warning("GitLab project %s not reachable: %s", self.settings.project, e)
            return False
        return True

    def run_preflight(self) -> None:
        """Skip the order cycle while GitLab cannot be reached."""
        if not self.ping():
            msg = f"GitLab project {self.settings.project} not reachable"
            raise BackendNotReadyError(msg)


    def list_components(self) -> list[str]:
        """Components of the offering, as configured."""
        return list(self.backend_components.keys())

    def get_resource_metadata(self, resource_backend_id: str) -> dict | None:
        """None: the metadata is written at creation and when a pipeline finishes."""
        del resource_backend_id
        return None

    def _pull_backend_resource(self, resource_backend_id: str) -> BackendResourceInfo | None:
        """A pipeline is no inventory: the backend cannot tell whether a resource exists."""
        del resource_backend_id
        return None

    def add_users_to_resource(
        self, waldur_resource: WaldurResource, user_ids: set[str], **kwargs: dict
    ) -> set[str]:
        """Pipelines do not manage users: nobody is added, and nothing failed."""
        del kwargs
        if user_ids:
            logger.info(
                "Users are not managed by pipelines; %d user(s) of %s not added",
                len(user_ids),
                waldur_resource.backend_id,
            )
        return AddedUsers()

    def remove_users_from_resource(
        self, waldur_resource: WaldurResource, usernames: set[str], **kwargs: dict
    ) -> list[str]:
        """Nobody was ever associated, so every user counts as removed."""
        del waldur_resource, kwargs
        return RemovedUsers(sorted(usernames))

    def recreate_missing_resource(self, waldur_resource: WaldurResource) -> bool:
        """Never: missing infrastructure cannot be detected, so it is not recreated."""
        del waldur_resource
        return False

    def list_resources(self) -> list[BackendResourceInfo]:
        """No inventory to import from."""
        return []

    def _get_usage_report(self, resource_backend_ids: list[str]) -> dict:
        del resource_backend_ids
        return {}

    def _collect_resource_limits(
        self, waldur_resource: WaldurResource
    ) -> tuple[dict[str, int], dict[str, int]]:
        del waldur_resource
        return {}, {}

    def _pre_create_resource(
        self, waldur_resource: WaldurResource, user_context: dict | None = None
    ) -> None:
        del waldur_resource, user_context

    def downscale_resource(self, resource_backend_id: str) -> bool:
        """Not supported: reported as not done rather than pretending."""
        logger.info("Downscaling is not supported for %s", resource_backend_id)
        return False

    def pause_resource(self, resource_backend_id: str) -> bool:
        """Not supported: reported as not done rather than pretending."""
        logger.info("Pausing is not supported for %s", resource_backend_id)
        return False

    def restore_resource(self, resource_backend_id: str) -> bool:
        """Nothing to restore: pausing and downscaling are not supported."""
        del resource_backend_id
        return False


# ----------------------------------------------------------------------
# Helpers
# ----------------------------------------------------------------------

def as_str(value: object) -> str:
    """The value if it is a string (the API client uses Unset and None), else ""."""
    return value if isinstance(value, str) else ""


def resource_dict(waldur_resource: WaldurResource) -> dict[str, Any]:
    """The resource as a dict, with its dict fields never missing."""
    data = waldur_resource.to_dict()
    for field in ("attributes", "limits", "options", "backend_metadata"):
        if not isinstance(data.get(field), dict):
            data[field] = {}
    return data


def frozen_params(waldur_resource: WaldurResource) -> dict[str, Any]:
    """The params stored on the resource at creation."""
    metadata = waldur_resource.backend_metadata
    if metadata is None or isinstance(metadata, Unset):
        return {}
    stored = metadata.to_dict().get("frozen_params")
    return stored if isinstance(stored, dict) else {}


def convert(text: str, kind: str) -> Any:  # noqa: ANN401
    """Convert a rendered param to its type."""
    if kind == "int":
        return int(text)
    if kind == "bool":
        if text.lower() in _TRUE:
            return True
        if text.lower() in _FALSE:
            return False
        msg = f"not a boolean: {text}"
        raise ValueError(msg)
    if kind == "json":
        return json.loads(text)
    return text

def resource_order(waldur_resource: WaldurResource, operation: str) -> OrderDetails | None:
    """The order being executed for a create or terminate, which the agent does not pass.

    Without it the templates would see no ``order`` when the order runs, though they
    saw one when it was checked.
    """
    if operation == "create":
        order = waldur_resource.creation_order
        expected = RequestTypes.CREATE
    else:
        order = waldur_resource.order_in_progress
        expected = RequestTypes.TERMINATE
    if isinstance(order, OrderDetails) and order.type_ == expected:
        return order
    return None

def pipeline_age(pipeline: dict) -> timedelta:
    """How long ago the pipeline was created."""
    created = pipeline.get("created_at")
    if not created:
        return timedelta(0)
    started = datetime.fromisoformat(created.replace("Z", "+00:00"))
    return datetime.now(timezone.utc) - started


def parse_dotenv(raw: str) -> dict[str, str]:
    """Parse a dotenv file into a dict."""
    values = {}
    for line in raw.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, _, value = stripped.partition("=")
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":  # noqa: PLR2004
            value = value[1:-1]
        values[key.strip()] = value
    return values
