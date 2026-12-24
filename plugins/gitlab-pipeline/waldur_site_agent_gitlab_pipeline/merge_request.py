"""Backend that provisions Waldur resources through merge requests to a GitOps repository.

Each order commits the resource's own files, rendered from the order, to a branch
and opens a merge request into the target branch. The agent does not merge: people
or auto-merge do, and merge request pipelines only validate. The order completes
when a pipeline on the target branch that contains the merged change succeeds,
which is the deployment.

What consumers can read in Waldur (order errors, the resource's backend metadata
and endpoints) never carries a merge request's URL, title or content: the
provider finds the merge request in GitLab by its branch, and in the agent's log.
"""

from __future__ import annotations

import logging
import posixpath
import re
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

from waldur_api_client.models.order_details import OrderDetails
from waldur_site_agent.backend.exceptions import BackendError

from waldur_site_agent_gitlab_pipeline.base import (
    RUNNING_JOB_STATUSES,
    GitLabBackendBase,
    InvalidOrderError,
    as_str,
)
from waldur_site_agent_gitlab_pipeline.client import (
    ACTIVE_STATUSES,
    SUCCESS_STATUSES,
    GitLabRequestError,
)
from waldur_site_agent_gitlab_pipeline.schemas import GitLabMergeRequestBackendSettingsSchema

__all__ = ["GitLabMergeRequestBackend"]

logger = logging.getLogger(__name__)

PENDING_KIND = "merge-request"
# Pipelines created this long before the merge still count: clocks differ.
_CLOCK_SKEW = timedelta(minutes=2)
_ANCESTRY_CACHE_LIMIT = 2000


class GitLabMergeRequestBackend(GitLabBackendBase):
    """Opens a merge request for each Waldur order and follows it until it is deployed."""

    settings_schema = GitLabMergeRequestBackendSettingsSchema
    settings: GitLabMergeRequestBackendSettingsSchema

    def __init__(self, backend_settings: dict, backend_components: dict[str, dict]) -> None:
        """Validate the settings, compile every template and create the GitLab client."""
        super().__init__(backend_settings, backend_components)
        self.backend_type = "gitlab-merge-request"
        self._ancestry: dict[tuple[str, str], bool] = {}

    def _templates(self) -> list[tuple[str, str]]:
        s = self.settings
        templates = super()._templates()
        for index, spec in enumerate(s.files):
            templates.append((f"files[{index}].path", spec.path))
            templates.append((f"files[{index}].content", spec.content))
        for operation, mr in s.operations.items():
            templates.append((f"operations.{operation}.title", mr.title))
            templates.append((f"operations.{operation}.description", mr.description))
            if mr.commit_message:
                templates.append((f"operations.{operation}.commit_message", mr.commit_message))
        return templates

    def _identity_metadata(self) -> dict[str, Any]:
        # Consumers can read the backend metadata: the repository is the provider's business.
        return {}

    # ------------------------------------------------------------------
    # Files and merge request text
    # ------------------------------------------------------------------

    def _check_operation(self, operation: str, context: dict[str, Any]) -> None:
        files = self._rendered_files(context)
        self._merge_request_text(operation, context)
        if operation == "create":
            with self._gitlab_errors("checking the change"):
                self._actions("create", files)

    def _rendered_files(self, context: dict[str, Any], *, content: bool = True) -> dict[str, str]:
        """The resource's files as the order leaves them, by path.

        Without ``content`` only the paths are rendered: terminate needs nothing
        else, and must not depend on templates that read the order.
        """
        files: dict[str, str] = {}
        for index, spec in enumerate(self.settings.files):
            path = self._render(spec.path, context, f"files[{index}].path").strip()
            self._check_path(path, index)
            if path in files:
                logger.warning("files[%s].path renders %r, which another file uses", index, path)
                msg = "two of the offering's files render the same path"
                raise InvalidOrderError(msg)
            text = ""
            if content:
                text = self._render(spec.content, context, f"files[{index}].content")
                if text and not text.endswith("\n"):
                    text += "\n"
            files[path] = text
        return files

    def _check_path(self, path: str, index: int) -> None:
        prefix = self.settings.path_prefix
        parts = path.split("/")
        if (
            not path.startswith(prefix)
            or len(path) <= len(prefix)
            or path.startswith("/")
            or any(part in ("", ".", "..") for part in parts)
            or posixpath.normpath(path) != path
            or any(_unsafe_char(char) for char in path)
        ):
            # The rejection reason reaches the consumer: the path and the prefix stay in the log.
            logger.warning("files[%s].path renders %r, not a plain path under %s", index, path,
                           prefix)
            msg = "a file path of the resource is not a plain path in the offering's directory"
            raise InvalidOrderError(msg)

    def _merge_request_text(self, operation: str, context: dict[str, Any]) -> tuple[str, str, str]:
        spec = self.settings.operations[operation]  # ty: ignore[invalid-argument-type]
        where = f"operations.{operation}"
        title = self._render(spec.title, context, f"{where}.title").strip()
        if not title:
            msg = f"{where}.title renders empty"
            raise InvalidOrderError(msg)
        description = _without_quick_actions(
            self._render(spec.description, context, f"{where}.description")
        )
        message = title
        if spec.commit_message:
            message = self._render(spec.commit_message, context, f"{where}.commit_message")
            message = message.strip() or title
        return title, description, message

    def _actions(self, operation: str, files: dict[str, str]) -> list[dict[str, str]]:
        """What to commit: the files that differ from the target branch.

        A create refuses a file that is already there: it belongs to another
        resource, or to nobody the agent knows, and the merge would overwrite it.
        """
        target = self.settings.target_branch
        actions = []
        for path, content in files.items():
            current = self.gitlab.get_file(path, target)
            if operation == "terminate":
                if current is not None:
                    actions.append({"action": "delete", "file_path": path})
            elif current is None:
                actions.append(
                    {"action": "create", "file_path": path, "content": content, "encoding": "text"}
                )
            elif operation == "create":
                logger.warning("%s already exists in %s: a new resource will not take it over",
                               path, target)
                msg = (
                    "a file of the new resource already exists in the repository; the "
                    "provider has to remove it or change how files are named"
                )
                raise InvalidOrderError(msg)
            elif not _same_text(current, content):
                actions.append(
                    {"action": "update", "file_path": path, "content": content, "encoding": "text"}
                )
        return actions

    def _branch_holds(self, branch: str, operation: str, files: dict[str, str]) -> bool:
        """Whether a branch pushed earlier holds the files as the order renders them now."""
        for path, content in files.items():
            current = self.gitlab.get_file(path, branch)
            if operation == "terminate":
                if current is not None:
                    return False
            elif current is None or not _same_text(current, content):
                return False
        return True

    def _branch(self, context: dict[str, Any]) -> str:
        """One branch per order: a restarted or retried order finds its own work."""
        return f"{self._resource_branches(context)}{as_str(context['order'].get('uuid'))}"

    def _resource_branches(self, context: dict[str, Any]) -> str:
        """The prefix of every branch of the resource."""
        resource_uuid = as_str(context["resource"].get("uuid"))
        order_uuid = as_str(context["order"].get("uuid"))
        if not resource_uuid or not order_uuid:
            msg = "the order being executed is unknown, so its branch cannot be named"
            raise BackendError(msg)
        return f"{self.settings.branch_prefix}{resource_uuid}/"

    # ------------------------------------------------------------------
    # Running an order
    # ------------------------------------------------------------------

    @contextmanager
    def _gitlab_errors(self, doing: str) -> Iterator[None]:
        """Keep GitLab's answers, which name paths and the project, out of the order's error.

        Consumers read the error; the provider finds the details in the agent's log.
        """
        try:
            yield
        except GitLabRequestError as e:
            logger.error("GitLab refused a request while %s: %s", doing, e)  # noqa: TRY400
            msg = f"GitLab refused a request while {doing}; the agent's log has the details"
            raise BackendError(msg) from e

    def _start(
        self, operation: str, context: dict[str, Any], order: OrderDetails | None
    ) -> tuple[str | None, dict[str, Any]]:
        with self._gitlab_errors("opening the change"):
            return self._open(operation, context, order)

    def _open(
        self, operation: str, context: dict[str, Any], order: OrderDetails | None
    ) -> tuple[str | None, dict[str, Any]]:
        """Open the operation's merge request, or pick up the one the order already has."""
        target = self.settings.target_branch
        resource_id = context["resource_id"]
        branch = self._branch(context)
        requests = [
            mr for mr in self.gitlab.list_merge_requests(branch, target) if _from_project(mr)
        ]
        retried = order is not None and as_str(order.backend_id).startswith(
            self.failed_pending_order_prefix
        )
        live = next((mr for mr in requests if mr["state"] != "closed"), None)
        if live is not None:
            logger.info(
                "Following merge request %s (%s) for %s of %s",
                live["web_url"],
                live["state"],
                operation,
                resource_id,
            )
            # A retry restarts the clock, and failures up to now no longer count.
            after, failed_at = self._retried_deployment(live) if retried else (0, 0)
            since = int(time.time()) if retried else 0
            return _pending_id(
                operation, live["iid"], after=after, since=since, failed_at=failed_at
            ), {}

        if operation == "terminate":
            self._close_stale_changes(context, branch)
        files = self._rendered_files(context, content=operation != "terminate")
        actions = self._actions(operation, files)
        # Pushed before the agent stopped, with no merge request yet.
        pushed = not requests and self.gitlab.branch_exists(branch)
        if not actions:
            if pushed:
                self.gitlab.delete_branch(branch)
                logger.info("Deleted branch %s: the order no longer changes anything", branch)
            logger.info("%s of %s changes no file in %s; nothing to merge", operation, resource_id,
                        target)
            return None, {}
        title, description, message = self._merge_request_text(operation, context)
        if requests or (pushed and not self._branch_holds(branch, operation, files)):
            # Its merge request was closed and the order retried, or the branch pushed
            # before a stop no longer matches the order: start the branch afresh.
            self.gitlab.create_commit(branch, message, actions, start_branch=target, force=True)
        elif pushed:
            logger.info("Branch %s exists; opening its merge request", branch)
        else:
            self.gitlab.create_commit(branch, message, actions, start_branch=target)
        mr = self.gitlab.create_merge_request(
            branch, target, title, description, self.settings.operations[operation].labels  # ty: ignore[invalid-argument-type]
        )
        logger.info("Opened merge request %s for %s of %s", mr["web_url"], operation, resource_id)
        return _pending_id(operation, mr["iid"]), {}

    def _close_stale_changes(self, context: dict[str, Any], branch: str) -> None:
        """Close the resource's other open merge requests: none may land after it is gone."""
        prefix = self._resource_branches(context)
        for mr in self.gitlab.list_open_merge_requests(self.settings.target_branch):
            if (
                _from_project(mr)
                and mr["source_branch"].startswith(prefix)
                and mr["source_branch"] != branch
            ):
                self.gitlab.close_merge_request(mr["iid"])
                logger.info("Closed merge request %s: its resource is being terminated",
                            mr["web_url"])

    def _retried_deployment(self, mr: dict) -> tuple[int, int]:
        """For a retried order whose merged change did not deploy: where failures stop counting.

        Returns the newest failed pipeline and when, by GitLab's clock, the failed
        pipelines last changed: pipelines up to the first, and failures not updated
        since the second, no longer count. When the offering says so, a new deployment
        pipeline is started, unless one newer than the failure is running or has
        succeeded: an earlier attempt at this retry may have started it.
        """
        if mr["state"] != "merged":
            return 0, 0
        containing = self._containing(mr)
        failed = [pipeline for pipeline in containing if pipeline["status"] == "failed"]
        after = int(failed[0]["id"]) if failed else 0
        failed_at = max((_epoch(pipeline.get("updated_at")) for pipeline in failed), default=0)
        if self.settings.start_deployment_on_retry and not any(
            int(pipeline["id"]) > after
            and (pipeline["status"] in ACTIVE_STATUSES or self._succeeded(pipeline))
            for pipeline in containing
        ):
            with self._gitlab_errors("starting a deployment pipeline"):
                pipeline = self.gitlab.create_pipeline(self.settings.target_branch, {})
            logger.info("Started deployment pipeline %s after a retry", pipeline["web_url"])
        return after, failed_at

    def check_pending_order(self, order_backend_id: str) -> bool:
        """True once the change is deployed, False while it waits; BackendError when it failed."""
        with self._gitlab_errors("following the change"):
            return self._check(order_backend_id)

    def _check(self, order_backend_id: str) -> bool:
        _, iid, after, since, failed_at = _parse_pending_id(order_backend_id)
        mr = self.gitlab.get_merge_request(iid)
        if mr["state"] == "closed":
            logger.warning("Merge request %s was closed without merging", mr["web_url"])
            msg = "The change was closed without being merged; Retry opens a new one"
            raise BackendError(msg)
        if mr["state"] != "merged":
            timeout = self.settings.merge_timeout_minutes
            if not timeout or _waited(mr.get("created_at"), since) <= timedelta(minutes=timeout):
                logger.info("Merge request %s is %s, waiting for the merge", mr["web_url"],
                            mr["state"])
                return False
            mr = self._close_unmerged(iid, timeout)
        outcome, pipeline = self._deployment(mr, after, since, failed_at)
        if outcome == "success":
            return True
        if outcome == "failed" and pipeline is not None:
            logger.warning(
                "Deployment pipeline %s of merge request %s failed", pipeline["web_url"],
                mr["web_url"]
            )
            jobs = self._failed_jobs(pipeline)
            msg = "The deployment of the change failed" + (
                "; failed: " + ", ".join(jobs) if jobs else ""
            )
            raise BackendError(msg)
        # The clock runs from the merge, a retry, or the start of the running pipeline,
        # whichever is latest: a deployment that was started late gets its full time.
        timeout = self.settings.deployment_timeout_minutes
        started = [_merged_at(mr), since]
        if pipeline is not None:
            started.append(_epoch(pipeline.get("created_at")))
        if _waited(None, max(started)) > timedelta(minutes=timeout):
            msg = f"No deployment of the change succeeded within {_minutes(timeout)}"
            raise BackendError(msg)
        logger.info(
            "Merge request %s is merged; waiting for its deployment%s",
            mr["web_url"],
            f" ({pipeline['web_url']} is {pipeline['status']})" if pipeline else "",
        )
        return False

    def _close_unmerged(self, iid: int, timeout: int) -> dict:
        """Close a merge request past its merge timeout, so it cannot land after the order failed.

        Raises the timeout error, unless the merge request was merged meanwhile: then
        it is returned, and its deployment is followed as usual.
        """
        try:
            self.gitlab.close_merge_request(iid)
        except GitLabRequestError:
            mr = self.gitlab.get_merge_request(iid)
            if mr["state"] != "merged":
                raise
        mr = self.gitlab.get_merge_request(iid)
        if mr["state"] == "merged":
            logger.info("Merge request %s was merged as its merge timeout ran out", mr["web_url"])
            return mr
        logger.warning("Closed merge request %s: not merged after %s", mr["web_url"],
                       _minutes(timeout))
        msg = f"The change was not merged within {_minutes(timeout)}; Retry opens a new one"
        raise BackendError(msg)

    def _containing(self, mr: dict) -> list[dict]:
        """Target-branch pipelines since the merge whose commit contains the change, newest first.

        The change is the commit that landed: the merge commit, the squash commit, or
        the merge request's head for a fast-forward merge.
        """
        commit = mr.get("merge_commit_sha") or mr.get("squash_commit_sha") or mr["sha"]
        merged = _merged_at(mr)
        since = (
            datetime.fromtimestamp(merged, timezone.utc) if merged else datetime.now(timezone.utc)
        ) - _CLOCK_SKEW
        return [
            pipeline
            for pipeline in self.gitlab.list_branch_pipelines(self.settings.target_branch, since)
            if pipeline.get("sha") and self._contains(pipeline["sha"], commit)
        ]

    def _succeeded(self, pipeline: dict) -> bool:
        return pipeline["status"] in SUCCESS_STATUSES or (
            pipeline["status"] == "manual" and self._only_manual_jobs_left(pipeline)
        )

    def _deployment(
        self, mr: dict, after: int = 0, since: int = 0, failed_at: int = 0
    ) -> tuple[str, dict | None]:
        """Where the deployment of a merged change stands, from the target branch's pipelines.

        A pipeline deploys the change when its commit contains the merged one; a later
        merge's pipeline does too, so the pipeline for the merged commit itself being
        cancelled as redundant does not matter. Returns ``success`` with the newest
        pipeline that succeeded; else ``running`` with one that has work left; else
        ``failed`` with the newest failure that still counts; else ``none``. A failure
        counts when it is newer than ``after``, or, for a retried order, was updated
        after ``failed_at``: jobs retried in GitLab that fail again count. Both times
        are GitLab's, so the agent's clock does not matter; an order retried before
        ``failed_at`` was recorded compares with ``since``, when it was retried.
        """
        containing = self._containing(mr)
        for pipeline in containing:
            if self._succeeded(pipeline):
                return "success", pipeline
        for pipeline in containing:
            if pipeline["status"] in ACTIVE_STATUSES:
                return "running", pipeline
        for pipeline in containing:
            if pipeline["status"] == "failed" and (
                int(pipeline["id"]) > after
                or (since and _epoch(pipeline.get("updated_at")) > (failed_at or since))
            ):
                return "failed", pipeline
        return "none", None

    def _contains(self, sha: str, commit: str) -> bool:
        key = (commit, sha)
        if key not in self._ancestry:
            if len(self._ancestry) > _ANCESTRY_CACHE_LIMIT:
                self._ancestry.clear()
            self._ancestry[key] = self.gitlab.is_ancestor(commit, sha)
        return self._ancestry[key]

    def _only_manual_jobs_left(self, pipeline: dict) -> bool:
        """A ``manual`` pipeline whose work is done: nothing runs or waits but manual jobs."""
        jobs = [*self.gitlab.list_jobs(pipeline["id"]), *self.gitlab.list_bridges(pipeline["id"])]
        return not any(
            job["status"] in RUNNING_JOB_STATUSES or job["status"] == "created" for job in jobs
        )

    def _finished_pipeline(self, order_backend_id: str) -> tuple[str | None, dict | None]:
        """The deployment to read results from: with outputs, the newest that ran their job."""
        operation, iid, after, since, failed_at = _parse_pending_id(order_backend_id)
        mr = self.gitlab.get_merge_request(iid)
        outcome, pipeline = self._deployment(mr, after, since, failed_at)
        if outcome != "success":
            return operation, None
        outputs = self.settings.outputs
        if outputs is not None:
            for candidate in self._containing(mr):
                if self._succeeded(candidate) and any(
                    job["name"] == outputs.job and job["status"] == "success"
                    for job in self.gitlab.list_jobs(candidate["id"])
                ):
                    return operation, candidate
        return operation, pipeline

    def diagnostics(self) -> bool:
        """Log the configuration (without the token) and check connectivity."""
        s = self.settings
        logger.info(
            "GitLab merge request backend: %s, project %s, target branch %s",
            s.gitlab_url,
            s.project,
            s.target_branch,
        )
        logger.info("  Operations: %s", ", ".join(s.operations))
        logger.info("  Files under %s: %d", s.path_prefix, len(s.files))
        logger.info("  Params: %s", ", ".join(s.params) or "-")
        outputs = f"{s.outputs.job}:{s.outputs.artifact_path}" if s.outputs else "-"
        logger.info("  Outputs: %s", outputs)
        return self.ping()


def _from_project(mr: dict) -> bool:
    """Not from a fork: a fork's branch may carry the same name as the agent's."""
    source, target = mr.get("source_project_id"), mr.get("target_project_id")
    return source is None or source == target


# A line that starts with "/" after any indentation.
_QUICK_ACTION_LINE = re.compile(r"^([ \t]*)/", re.MULTILINE)


def _without_quick_actions(description: str) -> str:
    """Escape lines GitLab would run as quick actions (``/merge``, ``/label``).

    Consumer data in a description must not relabel, retarget or merge the merge
    request. Every line that starts with ``/`` is escaped, code included: telling
    code from a paragraph the way GitLab's Markdown parser does is easy to get
    wrong, and an escaped line in code does no harm.
    """
    return _QUICK_ACTION_LINE.sub(r"\1\\/", description)


def _pending_id(
    operation: str, iid: int, *, after: int = 0, since: int = 0, failed_at: int = 0
) -> str:
    pending = f"{operation}:{PENDING_KIND}:{iid}"
    if after:
        pending += f":after:{after}"
    if since:
        pending += f":since:{since}"
    if failed_at:
        pending += f":failedat:{failed_at}"
    return pending


def _parse_pending_id(order_backend_id: str) -> tuple[str | None, int, int, int, int]:
    """``<operation>:merge-request:<iid>[:after:<id>][:since:<epoch>][:failedat:<epoch>]``.

    Returns the operation, the IID, the failed pipeline up to which failures no
    longer count, when the order was retried by the agent's clock (0 when it was
    not), and when its failed pipelines last changed by GitLab's.
    """
    parts = order_backend_id.split(":")
    try:
        index = parts.index(PENDING_KIND)
        iid = int(parts[index + 1])
        rest = parts[index + 2 :]
        options = dict(zip(rest[::2], map(int, rest[1::2]), strict=True))
    except (ValueError, IndexError) as e:
        msg = f"order backend ID {order_backend_id!r} is not a merge request reference"
        raise BackendError(msg) from e
    operation = parts[index - 1] if index else None
    return (
        operation,
        iid,
        options.get("after", 0),
        options.get("since", 0),
        options.get("failedat", 0),
    )


def _same_text(current: str, content: str) -> bool:
    """Whether a stored file already holds the rendered text; line endings do not count."""
    return current.replace("\r\n", "\n") == content


# Characters a path must not hold: control characters, DEL, Unicode line breaks, backslash.
_UNSAFE_PATH_CHARS = frozenset("\x7f\x85\u2028\u2029\\")


def _unsafe_char(char: str) -> bool:
    return ord(char) < 32 or char in _UNSAFE_PATH_CHARS  # noqa: PLR2004


def _minutes(count: int) -> str:
    return "1 minute" if count == 1 else f"{count} minutes"


def _merged_at(mr: dict) -> int:
    """When the merge request was merged; GitLab leaves ``merged_at`` empty at times."""
    return _epoch(mr.get("merged_at")) or _epoch(mr.get("updated_at"))


def _epoch(value: object) -> int:
    moment = _parse_time(value)
    return int(moment.timestamp()) if moment else 0


def _waited(timestamp: object, since: int = 0) -> timedelta:
    """How long since the later of ``timestamp`` and ``since`` (epoch seconds)."""
    start = max(_epoch(timestamp), since)
    return timedelta(seconds=time.time() - start) if start else timedelta(0)


def _parse_time(value: object) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    return datetime.fromisoformat(value.replace("Z", "+00:00"))
