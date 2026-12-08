"""Backend that provisions Waldur resources by running GitLab CI/CD pipelines.

One pipeline per order: create, update and terminate each run the pipeline the
offering configures for them, with variables rendered from the order. The
pipeline ID is kept on the Waldur order, and the order stays EXECUTING until
the pipeline finishes (see ``check_pending_order``).
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from waldur_api_client.models.order_details import OrderDetails
from waldur_site_agent.backend.exceptions import BackendError, BackendNotReadyError

from waldur_site_agent_gitlab_pipeline.base import (
    RUNNING_JOB_STATUSES,
    GitLabBackendBase,
    InvalidOrderError,
    as_str,
    pipeline_age,
)
from waldur_site_agent_gitlab_pipeline.client import (
    FAILURE_STATUSES,
    SUCCESS_STATUSES,
    GitLabForbiddenError,
    GitLabNotFoundError,
)
from waldur_site_agent_gitlab_pipeline.schemas import GitLabPipelineBackendSettingsSchema

__all__ = ["GitLabPipelineBackend", "InvalidOrderError"]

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


class GitLabPipelineBackend(GitLabBackendBase):
    """Runs a GitLab pipeline for each Waldur order and tracks it until it finishes."""

    settings_schema = GitLabPipelineBackendSettingsSchema
    settings: GitLabPipelineBackendSettingsSchema

    def __init__(self, backend_settings: dict, backend_components: dict[str, dict]) -> None:
        """Validate the settings, compile every template and create the GitLab client."""
        super().__init__(backend_settings, backend_components)
        self.backend_type = "gitlab-pipeline"
        # Cleared on the first 403 from the pipeline-variables endpoint: the token
        # cannot read variables, so in-flight pipelines cannot be told apart.
        self._variables_readable = True
        self._variables_cache: dict[int, dict[str, str]] = {}
        self._token_user_id: int | None = None

    def _templates(self) -> list[tuple[str, str]]:
        s = self.settings
        templates = super()._templates()
        templates += [(f"common_variables.{k}", v) for k, v in s.common_variables.items()]
        for operation, spec in s.operations.items():
            templates += [
                (f"operations.{operation}.variables.{k}", v) for k, v in spec.variables.items()
            ]
        if s.concurrency_key:
            templates.append(("concurrency_key", s.concurrency_key))
        return templates

    def _check_operation(self, operation: str, context: dict[str, Any]) -> None:
        self._variables(operation, context, self._concurrency_key(context))

    def _start(
        self, operation: str, context: dict[str, Any], order: OrderDetails | None
    ) -> tuple[str | None, dict[str, Any]]:
        del order
        pending_id, pipeline = self._start_pipeline(operation, context)
        return pending_id, {"last_pipeline": _pipeline_summary(pipeline, operation)}

    def _finished_pipeline(self, order_backend_id: str) -> tuple[str | None, dict | None]:
        operation, pipeline_id = _parse_pending_id(order_backend_id)
        return operation, self.gitlab.get_pipeline(pipeline_id)

    def _result_metadata(self, operation: str | None, pipeline: dict) -> dict[str, Any]:
        return {"last_pipeline": _pipeline_summary(pipeline, operation or "")}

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
            resource_uuid, operation, as_str(context["order"].get("uuid"))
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
            job["status"] in RUNNING_JOB_STATUSES or job["status"] == "created" for job in jobs
        )

    def _wait_for(self, holder: dict, key: str) -> None:
        """Wait for the oldest pipeline holding ``key``; fail when it outlived the timeout.

        The order that started it errs at the timeout, so an older holder belongs to
        no order (left running): waiting for it would hold every order of the key
        for good.
        """
        timeout = self.settings.pipeline_timeout_minutes
        if pipeline_age(holder) > timedelta(minutes=timeout):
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

    def _cancel(self, pipeline_id: int) -> bool:
        try:
            self.gitlab.cancel_pipeline(pipeline_id)
        except Exception:
            logger.exception("Unable to cancel pipeline %s", pipeline_id)
            return False
        return True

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
        if pipeline_age(pipeline) > timedelta(minutes=self.settings.pipeline_timeout_minutes):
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
        if any(job["status"] in RUNNING_JOB_STATUSES for job in jobs):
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


# ----------------------------------------------------------------------
# Helpers
# ----------------------------------------------------------------------


def _request_marker(resource_uuid: str, operation: str, order_uuid: str) -> str:
    """Names the order a pipeline runs for: only that order adopts it."""
    marker = f"{resource_uuid}:{operation}"
    return f"{marker}:{order_uuid}" if order_uuid else marker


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
