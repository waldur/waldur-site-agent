"""Backend that provisions Waldur resources by running GitLab CI/CD pipelines.

One pipeline per order: create, update and terminate each run the pipeline the
offering configures for them, with variables rendered from the order. The
pipeline ID is kept on the Waldur order, and the order stays EXECUTING until
the pipeline finishes (see ``check_pending_order``).
"""

from __future__ import annotations

import json
import logging
import re
import time
from datetime import datetime, timedelta, timezone
from typing import Any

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

from waldur_site_agent_gitlab_pipeline.client import (
    FAILURE_STATUSES,
    SUCCESS_STATUSES,
    GitLabClient,
    GitLabForbiddenError,
    GitLabNotFoundError,
)
from waldur_site_agent_gitlab_pipeline.schemas import (
    GitLabPipelineBackendSettingsSchema,
    ParamSpec,
)
from waldur_site_agent_gitlab_pipeline.templating import Renderer, TemplateRenderError

logger = logging.getLogger(__name__)

CONTRACT_VERSION = 1

# Resource fields passed to pipelines in the context variable.
_CONTRACT_RESOURCE_FIELDS = (
    "uuid",
    "name",
    "slug",
    "backend_id",
    "attributes",
    "limits",
    "options",
    "plan_uuid",
    "plan_name",
    "end_date",
    "customer_uuid",
    "customer_slug",
    "customer_name",
    "project_uuid",
    "project_slug",
    "project_name",
    "offering_uuid",
    "offering_slug",
    "offering_name",
)

_PLAY_ATTEMPTS_AFTER_CREATE = 3
_PLAY_RETRY_DELAY = 2.0
# Job statuses of work that is queued or under way; "created" jobs wait for a stage
# or a manual job, so they count only when nothing ahead of them still runs.
_RUNNING_JOB_STATUSES = frozenset(
    {"pending", "preparing", "waiting_for_resource", "waiting_for_callback", "running", "scheduled"}
)
_TRUE = frozenset({"true", "1", "yes", "on"})
_FALSE = frozenset({"false", "0", "no", "off"})


class InvalidOrderError(BackendError):
    """The order's data does not satisfy the offering's rules; the message says why."""


class GitLabPipelineBackend(BaseBackend):
    """Runs a GitLab pipeline for each Waldur order and tracks it until it finishes."""

    supports_async_orders = True
    failed_pending_order_prefix = "failed:"
    supports_cycle_preflight = True
    handles_update_orders = True

    def __init__(self, backend_settings: dict, backend_components: dict[str, dict]) -> None:
        """Validate the settings, compile every template and create the GitLab client."""
        super().__init__(backend_settings, backend_components)
        self.backend_type = "gitlab-pipeline"
        self.settings = GitLabPipelineBackendSettingsSchema.model_validate(backend_settings)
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
        self._check_templates()
        # Cleared on the first 403 from the pipeline-variables endpoint: the token
        # cannot read variables, so in-flight pipelines cannot be told apart.
        self._variables_readable = True
        self._variables_cache: dict[int, dict[str, str]] = {}
        self._token_user_id: int | None = None
        self._sleep = time.sleep

    def _check_templates(self) -> None:
        s = self.settings
        templates: list[tuple[str, str]] = [("resource_id", s.resource_id)]
        templates += [(f"params.{name}", spec.value) for name, spec in s.params.items()]
        templates += [(f"common_variables.{k}", v) for k, v in s.common_variables.items()]
        for operation, spec in s.operations.items():
            templates += [
                (f"operations.{operation}.variables.{k}", v) for k, v in spec.variables.items()
            ]
        if s.concurrency_key:
            templates.append(("concurrency_key", s.concurrency_key))
        if s.outputs:
            for index, endpoint in enumerate(s.outputs.endpoints):
                templates.append((f"outputs.endpoints[{index}].name", endpoint.name))
                templates.append((f"outputs.endpoints[{index}].url", endpoint.url))
        for where, source in templates:
            self._renderer.check(source, where)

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
        resource = _resource_dict(waldur_resource)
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
            return _convert(text, spec.type)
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
        existing = _str(waldur_resource.backend_id)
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
        stored = _frozen_params(waldur_resource)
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

    def _concurrency_key(self, context: dict[str, Any]) -> str | None:
        if not self.settings.concurrency_key:
            return None
        key = self._render(self.settings.concurrency_key, context, "concurrency_key").strip()
        return key or None

    def _variables(
        self, operation: str, context: dict[str, Any], key: str | None
    ) -> dict[str, str]:
        spec = self.settings.operations[operation]  # type: ignore[index]
        templates = {**self.settings.common_variables, **spec.variables}
        variables = {
            name: self._render(source, context, f"variables.{name}")
            for name, source in templates.items()
        }
        resource_uuid = context["resource"].get("uuid", "")
        variables["WALDUR_OPERATION"] = operation
        variables["WALDUR_RESOURCE_UUID"] = resource_uuid
        variables["WALDUR_RESOURCE_ID"] = context["resource_id"]
        variables["WALDUR_REQUEST"] = _request_marker(
            resource_uuid, operation, _str(context["order"].get("uuid"))
        )
        if key:
            variables["WALDUR_CONCURRENCY_KEY"] = key
        if self.settings.context_variable:
            variables[self.settings.context_variable] = json.dumps(
                _contract(context), ensure_ascii=False
            )
        return variables

    # ------------------------------------------------------------------
    # Pipelines
    # ------------------------------------------------------------------

    def _start_pipeline(self, operation: str, context: dict[str, Any]) -> tuple[str, dict]:
        """Run the operation's pipeline, or adopt one this agent already started for it.

        Returns the pending order ID (``<operation>:<pipeline id>``) and the pipeline.
        Raises BackendNotReadyError while another pipeline holds the concurrency key.
        """
        key = self._concurrency_key(context)
        variables = self._variables(operation, context, key)
        in_flight = self._find_in_flight(variables["WALDUR_REQUEST"], key)
        if in_flight is not None:
            logger.info(
                "Adopting pipeline %s already running for %s of %s",
                in_flight["web_url"],
                operation,
                context["resource_id"],
            )
            pipeline = in_flight
        else:
            pipeline = self.gitlab.create_pipeline(self.settings.ref, variables)
            logger.info(
                "Started %s pipeline %s for %s",
                operation,
                pipeline["web_url"],
                context["resource_id"],
            )
            try:
                self._play_waiting_jobs(pipeline["id"], operation, _PLAY_ATTEMPTS_AFTER_CREATE)
            except (BackendError, BackendNotReadyError) as e:
                # The pipeline exists: record it, and play the jobs when it is checked.
                logger.warning("Unable to play the jobs of pipeline %s: %s", pipeline["web_url"], e)
        return f"{operation}:{pipeline['id']}", pipeline

    def _pipeline_variables(self, pipeline_id: int) -> dict[str, str] | None:
        if not self._variables_readable:
            return None
        if pipeline_id not in self._variables_cache:
            try:
                self._variables_cache[pipeline_id] = self.gitlab.get_pipeline_variables(
                    pipeline_id
                )
            except GitLabNotFoundError:
                # Deleted since it was listed: it runs nothing and holds no key.
                return {}
            except GitLabForbiddenError:
                if self._started_by_another_user(pipeline_id):
                    # A Developer may read only the variables of its own pipelines.
                    # The agent starts its pipelines with its token, so this one is
                    # not the agent's: it holds no key and is never adopted.
                    self._variables_cache[pipeline_id] = {}
                    return {}
                logger.warning(
                    "The GitLab token cannot read pipeline variables; in-flight pipelines "
                    "cannot be matched to orders, so a retried order may start a second "
                    "pipeline. Give the token the Developer role or higher."
                )
                self._variables_readable = False
                return None
        return self._variables_cache[pipeline_id]

    def _started_by_another_user(self, pipeline_id: int) -> bool:
        try:
            if self._token_user_id is None:
                self._token_user_id = self.gitlab.get_current_user()["id"]
            owner = (self.gitlab.get_pipeline(pipeline_id).get("user") or {}).get("id")
        except (BackendError, BackendNotReadyError, KeyError) as e:
            logger.warning("Unable to tell who started pipeline %s: %s", pipeline_id, e)
            return False
        return owner is not None and owner != self._token_user_id

    def _find_in_flight(self, request: str, key: str | None) -> dict | None:
        """The unfinished pipeline started for this request, if any.

        Raises BackendNotReadyError when another unfinished pipeline holds ``key``.
        A ``manual`` pipeline older than the pipeline timeout is not looked at: its
        order has erred or cancelled it by then, and nothing in it runs unless someone
        plays a job by hand.
        """
        timeout = timedelta(minutes=self.settings.pipeline_timeout_minutes)
        active = self.gitlab.list_active_pipelines(
            self.settings.ref, manual_since=datetime.now(timezone.utc) - timeout
        )
        active_ids = {pipeline["id"] for pipeline in active}
        self._variables_cache = {
            pipeline_id: variables
            for pipeline_id, variables in self._variables_cache.items()
            if pipeline_id in active_ids
        }
        holders = []
        for pipeline in active:
            variables = self._pipeline_variables(pipeline["id"])
            if variables is None:
                break
            if variables.get("WALDUR_REQUEST") == request:
                return pipeline
            if (
                key
                and variables.get("WALDUR_CONCURRENCY_KEY") == key
                and not self._only_manual_jobs_left(pipeline)
            ):
                holders.append(pipeline)
        if key and holders:
            self._wait_for(holders[-1], key)
        if key and not self._variables_readable:
            running = [p for p in active if p["status"] != "manual"]
            if running:
                msg = (
                    f"{len(running)} pipeline(s) running in {self.settings.project} and their "
                    f"variables are unreadable, so {key} may be among them; waiting"
                )
                raise BackendNotReadyError(msg)
        return None

    def _only_manual_jobs_left(self, pipeline: dict) -> bool:
        """A ``manual`` pipeline that did its work: nothing runs or waits but manual jobs.

        Such a pipeline keeps its ``manual`` status for good, so it must not hold the
        concurrency key.
        """
        if pipeline["status"] != "manual":
            return False
        jobs = [*self.gitlab.list_jobs(pipeline["id"]), *self.gitlab.list_bridges(pipeline["id"])]
        return not any(
            job["status"] in _RUNNING_JOB_STATUSES or job["status"] == "created" for job in jobs
        )

    def _wait_for(self, holder: dict, key: str) -> None:
        """Wait for the oldest pipeline holding ``key``; fail when it outlived the timeout.

        The order that started it errs at the timeout, so an older holder belongs to
        no order (left running): waiting for it would hold every order of the key
        for good.
        """
        timeout = self.settings.pipeline_timeout_minutes
        if _age(holder) > timedelta(minutes=timeout):
            msg = (
                f"pipeline {holder['web_url']} for {key} has not finished after {timeout} "
                "minutes and blocks this order; finish or cancel it in GitLab, then retry"
            )
            raise BackendError(msg)
        msg = f"pipeline {holder['web_url']} for {key} has not finished; waiting for it"
        raise BackendNotReadyError(msg)

    def _play_waiting_jobs(self, pipeline_id: int, operation: str | None, attempts: int) -> bool:
        """Play the operation's manual jobs that wait in the pipeline; True if any was played."""
        names = self._play_job_names(operation)
        if not names:
            return False
        for attempt in range(attempts):
            waiting = [
                job
                for job in self.gitlab.list_jobs(pipeline_id)
                if job["status"] == "manual" and job["name"] in names
            ]
            for job in waiting:
                self.gitlab.play_job(job["id"])
                logger.info("Played manual job %s of pipeline %s", job["name"], pipeline_id)
            if waiting:
                return True
            if attempt + 1 < attempts:
                # Jobs turn from "created" to "manual" shortly after the pipeline is made.
                self._sleep(_PLAY_RETRY_DELAY)
        return False

    def _play_job_names(self, operation: str | None) -> set[str]:
        operations = self.settings.operations
        if operation in operations:
            return set(operations[operation].play_jobs)  # type: ignore[index]
        # An ID without an operation: any job the offering plays.
        return {name for spec in operations.values() for name in spec.play_jobs}

    def _failure_message(self, pipeline: dict) -> str:
        message = f"Pipeline {pipeline['web_url']} {pipeline['status']}"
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
                where = f" ({downstream['web_url']})" if downstream.get("web_url") else ""
                details.append(f"{bridge['stage']}/{bridge['name']}{where}")
        except Exception:
            logger.exception("Unable to list the failed jobs of pipeline %s", pipeline["id"])
        if details:
            message += "; failed: " + ", ".join(details)
        return message

    def _cancel(self, pipeline_id: int) -> bool:
        try:
            self.gitlab.cancel_pipeline(pipeline_id)
        except Exception:
            logger.exception("Unable to cancel pipeline %s", pipeline_id)
            return False
        return True

    # ------------------------------------------------------------------
    # Orders
    # ------------------------------------------------------------------

    def evaluate_pending_order(
        self, order: OrderDetails, waldur_rest_client: AuthenticatedClient
    ) -> PendingOrderDecision:
        """Reject, with the reason, an order the pipeline could not or must not run."""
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
            self._variables(operation, context, self._concurrency_key(context))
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
        """Start the create pipeline.

        The ID the processor generated is not used: the offering's ``resource_id``
        template decides it, and a resource that already has one keeps it.
        """
        del resource_backend_id, user_context
        context = self._prepare(
            waldur_resource, "create", _resource_order(waldur_resource, "create")
        )
        if not _str(waldur_resource.backend_id) and self.waldur_rest_client is not None:
            # Checked again here: two orders for one backend ID can both pass the
            # check while pending, before either resource has the ID.
            self._check_unique(waldur_resource, context["resource_id"], self.waldur_rest_client)
        frozen = {
            name: context["params"][name]
            for name, spec in self.settings.params.items()
            if spec.frozen
        }
        metadata = {
            **(_resource_dict(waldur_resource).get("backend_metadata") or {}),
            "gitlab_project": self.settings.project,
            "frozen_params": frozen,
        }
        if frozen != _frozen_params(waldur_resource):
            # Stored before the pipeline runs: updates and terminations act on what
            # these values name, so a pipeline must not run without them on record.
            self._set_metadata(waldur_resource, metadata)
        pending_id, pipeline = self._start_pipeline("create", context)
        metadata["last_pipeline"] = _pipeline_summary(pipeline, "create")
        return BackendResourceInfo(
            backend_id=context["resource_id"],
            pending_order_id=pending_id,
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
        """Start the update pipeline with the resource as the order leaves it."""
        if "update" not in self.settings.operations:
            msg = "this offering does not apply changes to existing resources"
            raise InvalidOrderError(msg)
        context = self._prepare(waldur_resource, "update", order)
        pending_id, _ = self._start_pipeline("update", context)
        return pending_id

    def delete_resource(self, waldur_resource: WaldurResource, **kwargs: str) -> str | None:
        """Start the terminate pipeline; nothing to do for a resource never created."""
        del kwargs
        if not _str(waldur_resource.backend_id):
            logger.info("Resource %s has no backend ID, nothing to remove", waldur_resource.name)
            return None
        if "terminate" not in self.settings.operations:
            logger.warning(
                "No terminate pipeline is configured: the infrastructure of %s (%s) stays",
                waldur_resource.name,
                waldur_resource.backend_id,
            )
            return None
        context = self._prepare(
            waldur_resource, "terminate", _resource_order(waldur_resource, "terminate")
        )
        pending_id, _ = self._start_pipeline("terminate", context)
        return pending_id

    def check_pending_order(self, order_backend_id: str) -> bool:
        """True when the pipeline succeeded, False while it runs; BackendError when it failed."""
        operation, pipeline_id = _parse_pending_id(order_backend_id)
        pipeline = self.gitlab.get_pipeline(pipeline_id)
        status = pipeline["status"]
        if status in SUCCESS_STATUSES:
            return True
        if status in FAILURE_STATUSES:
            raise BackendError(self._failure_message(pipeline))
        if status == "manual":
            try:
                played = self._play_waiting_jobs(pipeline_id, operation, attempts=1)
            except BackendError as e:
                cancelled = self._cancel(pipeline_id)
                msg = (
                    f"Unable to play the manual jobs of pipeline {pipeline['web_url']}: {e}"
                    + ("; cancelled it" if cancelled else "")
                )
                raise BackendError(msg) from e
            if played:
                return False
            if self._manual_pipeline_done(pipeline):
                return True
        if _age(pipeline) > timedelta(minutes=self.settings.pipeline_timeout_minutes):
            cancelled = self.settings.cancel_on_timeout and self._cancel(pipeline_id)
            msg = (
                f"Pipeline {pipeline['web_url']} has not finished after "
                f"{self.settings.pipeline_timeout_minutes} minutes"
                + ("; cancelled it" if cancelled else "; it was left running")
            )
            raise BackendError(msg)
        logger.info("Pipeline %s is %s", pipeline["web_url"], status)
        return False

    def _manual_pipeline_done(self, pipeline: dict) -> bool:
        """Decide a ``manual`` pipeline from its jobs, not its status.

        GitLab reports ``manual`` whenever a blocking manual job waits, also when it is
        the last one (a manual destroy after apply). True when only unplayed manual jobs
        are left; False while jobs still run; BackendError when work waits behind a
        manual job this offering does not play.
        """
        jobs = [*self.gitlab.list_jobs(pipeline["id"]), *self.gitlab.list_bridges(pipeline["id"])]
        if any(job["status"] in _RUNNING_JOB_STATUSES for job in jobs):
            return False
        waiting = sorted(job["name"] for job in jobs if job["status"] == "manual")
        if not any(job["status"] == "created" for job in jobs):
            logger.info(
                "Pipeline %s finished its work; manual job(s) %s left unplayed",
                pipeline["web_url"],
                ", ".join(waiting) or "(none)",
            )
            return True
        cancelled = self._cancel(pipeline["id"])
        msg = (
            f"Pipeline {pipeline['web_url']} waits for manual job(s) "
            f"{', '.join(waiting) or '(unknown)'}, which this offering does not play"
            + ("; cancelled it" if cancelled else "")
        )
        raise BackendError(msg)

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
        operation, pipeline_id = _parse_pending_id(_str(order.backend_id))
        pipeline = self.gitlab.get_pipeline(pipeline_id)
        metadata = _resource_dict(waldur_resource).get("backend_metadata") or {}
        metadata["last_pipeline"] = _pipeline_summary(pipeline, operation or "")
        endpoints: list[dict[str, str]] = []
        if self.settings.outputs is not None:
            try:
                outputs = self._read_outputs(pipeline_id)
            except Exception as e:
                logger.warning("No outputs from pipeline %s: %s", pipeline["web_url"], e)
            else:
                metadata["outputs"] = outputs
                endpoints = self._render_endpoints(waldur_resource, operation, order, outputs)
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

    def _read_outputs(self, pipeline_id: int) -> dict[str, Any]:
        spec = self.settings.outputs
        assert spec is not None  # noqa: S101  checked by the caller
        jobs = [job for job in self.gitlab.list_jobs(pipeline_id) if job["name"] == spec.job]
        if not jobs:
            msg = f"job {spec.job} is not in the pipeline"
            raise BackendError(msg)
        raw = self.gitlab.get_job_artifact(jobs[0]["id"], spec.artifact_path).decode()
        if spec.format == "dotenv":
            return _parse_dotenv(raw)
        data = json.loads(raw)
        if not isinstance(data, dict):
            msg = f"{spec.artifact_path} holds {type(data).__name__}, not a JSON object"
            raise BackendError(msg)
        return data

    def _render_endpoints(
        self,
        waldur_resource: WaldurResource,
        operation: str | None,
        order: OrderDetails,
        outputs: dict[str, Any],
    ) -> list[dict[str, str]]:
        spec = self.settings.outputs
        assert spec is not None  # noqa: S101  checked by the caller
        operation = operation if operation in ("create", "update") else "create"
        try:
            # The context the pipeline was started with: for an update, the resource
            # as the order leaves it (Waldur applies the order after this).
            context = self._prepare(waldur_resource, operation, order)
        except InvalidOrderError as e:
            logger.warning("Endpoints rendered with the stored params only: %s", e)
            context = self._context(waldur_resource, operation, order)
            context["params"] = _frozen_params(waldur_resource)
        context["outputs"] = outputs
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

    def diagnostics(self) -> bool:
        """Log the configuration (without the token) and check connectivity."""
        s = self.settings
        logger.info(
            "GitLab pipeline backend: %s, project %s, ref %s", s.gitlab_url, s.project, s.ref
        )
        logger.info("  Operations: %s", ", ".join(s.operations))
        logger.info("  Params: %s", ", ".join(s.params) or "-")
        logger.info("  Concurrency key: %s", s.concurrency_key or "-")
        outputs = f"{s.outputs.job}:{s.outputs.artifact_path}" if s.outputs else "-"
        logger.info("  Outputs: %s", outputs)
        return self.ping()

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


def _str(value: object) -> str:
    return value if isinstance(value, str) else ""


def _resource_dict(waldur_resource: WaldurResource) -> dict[str, Any]:
    data = waldur_resource.to_dict()
    for field in ("attributes", "limits", "options", "backend_metadata"):
        if not isinstance(data.get(field), dict):
            data[field] = {}
    return data


def _frozen_params(waldur_resource: WaldurResource) -> dict[str, Any]:
    metadata = waldur_resource.backend_metadata
    if metadata is None or isinstance(metadata, Unset):
        return {}
    stored = metadata.to_dict().get("frozen_params")
    return stored if isinstance(stored, dict) else {}


def _convert(text: str, kind: str) -> Any:  # noqa: ANN401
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


def _request_marker(resource_uuid: str, operation: str, order_uuid: str) -> str:
    """Names the order a pipeline runs for: only that order adopts it."""
    marker = f"{resource_uuid}:{operation}"
    return f"{marker}:{order_uuid}" if order_uuid else marker


def _resource_order(waldur_resource: WaldurResource, operation: str) -> OrderDetails | None:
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


def _contract(context: dict[str, Any]) -> dict[str, Any]:
    resource = context["resource"]
    previous = context["previous"]
    return {
        "version": CONTRACT_VERSION,
        "operation": context["operation"],
        "resource_id": context["resource_id"],
        "params": context["params"],
        "resource": {field: resource.get(field) for field in _CONTRACT_RESOURCE_FIELDS},
        "previous": (
            {field: previous.get(field) for field in ("limits", "options", "plan_uuid")}
            if previous
            else None
        ),
        "order_uuid": context["order"].get("uuid"),
    }


def _parse_pending_id(order_backend_id: str) -> tuple[str | None, int]:
    operation, _, pipeline = order_backend_id.rpartition(":")
    try:
        return operation or None, int(pipeline)
    except ValueError as e:
        msg = f"order backend ID {order_backend_id!r} is not a GitLab pipeline reference"
        raise BackendError(msg) from e


def _pipeline_summary(pipeline: dict, operation: str) -> dict[str, Any]:
    return {
        "id": pipeline["id"],
        "url": pipeline.get("web_url", ""),
        "operation": operation,
        "status": pipeline.get("status", ""),
    }


def _age(pipeline: dict) -> timedelta:
    created = pipeline.get("created_at")
    if not created:
        return timedelta(0)
    started = datetime.fromisoformat(created.replace("Z", "+00:00"))
    return datetime.now(timezone.utc) - started


def _parse_dotenv(raw: str) -> dict[str, str]:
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
