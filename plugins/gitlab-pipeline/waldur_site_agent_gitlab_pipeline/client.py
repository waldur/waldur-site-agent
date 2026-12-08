"""Minimal GitLab REST API v4 client for pipelines, jobs and artifacts."""

from __future__ import annotations

import contextlib
import logging
from collections.abc import Callable
from datetime import datetime
from typing import Any
from urllib.parse import quote

import httpx
from waldur_site_agent.backend.exceptions import BackendError, BackendNotReadyError

logger = logging.getLogger(__name__)

# Statuses of a pipeline that has not finished.
ACTIVE_STATUSES = frozenset(
    {
        "created",
        "waiting_for_resource",
        "preparing",
        "pending",
        "running",
        "scheduled",
        "manual",
    }
)
SUCCESS_STATUSES = frozenset({"success"})
FAILURE_STATUSES = frozenset({"failed", "canceled", "skipped"})

_MAX_PAGES = 20


class GitLabRequestError(BackendError):
    """GitLab refused a request; trying it again unchanged will not help."""


class GitLabForbiddenError(GitLabRequestError):
    """The token may not do this (HTTP 403)."""


class GitLabNotFoundError(GitLabRequestError):
    """The object does not exist, or the token cannot see it (HTTP 404)."""


class GitLabClient:
    """Calls the GitLab API for one project."""

    def __init__(
        self,
        base_url: str,
        token: str,
        project: str,
        *,
        auth_scheme: str = "private-token",
        verify_tls: bool = True,
        timeout: float = 30,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        """Create a client for ``project`` (path or numeric ID)."""
        self.base_url = base_url.rstrip("/")
        self.project = project
        headers = {"Accept": "application/json"}
        if auth_scheme == "oauth":
            headers["Authorization"] = f"Bearer {token}"
        else:
            headers["PRIVATE-TOKEN"] = token
        self._http = httpx.Client(
            base_url=f"{self.base_url}/api/v4/projects/{quote(project, safe='')}",
            headers=headers,
            verify=verify_tls,
            timeout=timeout,
            transport=transport,
        )

    def _request(self, method: str, path: str, **kwargs: Any) -> httpx.Response:  # noqa: ANN401
        try:
            response = self._http.request(method, path, **kwargs)
        except httpx.TransportError as e:
            msg = f"GitLab unreachable ({method} {path}): {e}"
            raise BackendNotReadyError(msg) from e
        if (
            response.status_code >= httpx.codes.INTERNAL_SERVER_ERROR
            or response.status_code == httpx.codes.TOO_MANY_REQUESTS
        ):
            # Overload and rate limits say nothing about the order: try it again later.
            msg = f"GitLab error {response.status_code} on {method} {path}, will retry"
            raise BackendNotReadyError(msg)
        if response.status_code == httpx.codes.FORBIDDEN:
            msg = f"GitLab refused {method} {path} (403): {_message(response)}"
            raise GitLabForbiddenError(msg)
        if response.status_code == httpx.codes.NOT_FOUND:
            what = f"{method} {path}" if path else "the project"
            msg = (
                f"GitLab answered 404 for {what} in {self.project}: it does not exist, "
                "or the token cannot see it"
            )
            raise GitLabNotFoundError(msg)
        if response.is_error:
            msg = f"GitLab rejected {method} {path} ({response.status_code}): {_message(response)}"
            raise GitLabRequestError(msg)
        return response

    def _paginated(
        self,
        path: str,
        params: dict[str, Any],
        stop: Callable[[dict], bool] | None = None,
    ) -> list[dict]:
        """Every page of a listing, up to ``_MAX_PAGES``; ``stop`` ends it at the first match."""
        items: list[dict] = []
        page = 1
        while page:
            if page > _MAX_PAGES:
                logger.warning(
                    "GitLab lists more than %s items for %s %s; the older ones are not read",
                    _MAX_PAGES * 100,
                    path,
                    params,
                )
                break
            response = self._request("GET", path, params={**params, "per_page": 100, "page": page})
            for item in response.json():
                if stop is not None and stop(item):
                    return items
                items.append(item)
            next_page = response.headers.get("x-next-page", "")
            page = int(next_page) if next_page else 0
        return items

    def get_project(self) -> dict:
        """Return the project; used as the connectivity check."""
        return self._request("GET", "").json()

    def create_pipeline(self, ref: str, variables: dict[str, str]) -> dict:
        """Create a pipeline through the pipelines API (``CI_PIPELINE_SOURCE=api``).

        Values reach the jobs literally: GitLab expands ``$NAME`` in pipeline variables
        to the project's CI variables, protected ones included, so a ``$`` in a resource
        name would otherwise pull the provider's secrets into the job's input.
        """
        body = {
            "ref": ref,
            "variables": [
                {"key": key, "value": _literal(value), "variable_type": "env_var"}
                for key, value in variables.items()
            ],
        }
        return self._request("POST", "/pipeline", json=body).json()

    def get_current_user(self) -> dict:
        """The user the token acts as (a bot user for project and group tokens)."""
        return self._request("GET", f"{self.base_url}/api/v4/user").json()

    def get_pipeline(self, pipeline_id: int) -> dict:
        """Return one pipeline."""
        return self._request("GET", f"/pipelines/{pipeline_id}").json()

    def list_active_pipelines(self, ref: str, manual_since: datetime | None = None) -> list[dict]:
        """API-started pipelines on ``ref`` that have not finished, newest first.

        A ``manual`` pipeline created before ``manual_since`` is left out. GitLab keeps
        a pipeline at ``manual`` for good when its last job is a blocking manual one,
        so without a limit every such pipeline ever run would be listed and checked.

        The newest page is read in one request and filtered here, so it is one
        snapshot: queried one status at a time, a pipeline that moves between
        ``running`` and ``manual`` while the queries run (a manual gate does) is
        in neither answer. Pipelines older than that page are queried by status,
        since every GitLab version filters by one ``status`` and time-window
        filters are not available in all of them.
        """

        def stale(pipeline: dict) -> bool:
            return (
                manual_since is not None
                and pipeline["status"] == "manual"
                and bool(pipeline.get("created_at"))
                and _created(pipeline) < manual_since
            )

        query = {"ref": ref, "source": "api", "order_by": "id", "sort": "desc"}
        recent = self._request("GET", "/pipelines", params={**query, "per_page": 100}).json()
        found = {
            p["id"]: p for p in recent if p["status"] in ACTIVE_STATUSES and not stale(p)
        }
        if len(recent) == 100:  # noqa: PLR2004 -- a full page: there are older pipelines
            oldest = min(p["id"] for p in recent)
            for status in sorted(ACTIVE_STATUSES - {"scheduled"}):
                # Newest first: the first stale manual pipeline ends the manual listing.
                listed = self._paginated("/pipelines", {**query, "status": status}, stop=stale)
                for pipeline in listed:
                    if pipeline["id"] < oldest:
                        found.setdefault(pipeline["id"], pipeline)
        return sorted(found.values(), key=lambda pipeline: pipeline["id"], reverse=True)

    def get_pipeline_variables(self, pipeline_id: int) -> dict[str, str]:
        """Variables the pipeline was created with."""
        response = self._request("GET", f"/pipelines/{pipeline_id}/variables")
        # Stored as sent: undo the escaping of create_pipeline.
        return {
            item["key"]: (item.get("value") or "").replace("$$", "$") for item in response.json()
        }

    def list_jobs(self, pipeline_id: int) -> list[dict]:
        """Jobs of the pipeline (latest attempt of each)."""
        return self._paginated(f"/pipelines/{pipeline_id}/jobs", {})

    def list_bridges(self, pipeline_id: int) -> list[dict]:
        """Trigger jobs of the pipeline, with their downstream pipelines."""
        return self._paginated(f"/pipelines/{pipeline_id}/bridges", {})

    def play_job(self, job_id: int) -> dict:
        """Start a manual job."""
        return self._request("POST", f"/jobs/{job_id}/play").json()

    def cancel_pipeline(self, pipeline_id: int) -> dict:
        """Cancel the pipeline's unfinished jobs."""
        return self._request("POST", f"/pipelines/{pipeline_id}/cancel").json()

    def get_job_artifact(self, job_id: int, artifact_path: str) -> bytes:
        """One file from a job's artifacts archive."""
        path = quote(artifact_path.lstrip("/"), safe="/")
        return self._request("GET", f"/jobs/{job_id}/artifacts/{path}").content

    # ------------------------------------------------------------------
    # Repository, merge requests and branch pipelines
    # ------------------------------------------------------------------

    def get_file(self, path: str, ref: str) -> str | None:
        """The text of a file on ``ref``; None when there is no such file."""
        try:
            response = self._request(
                "GET", f"/repository/files/{quote(path, safe='')}/raw", params={"ref": ref}
            )
        except GitLabNotFoundError:
            return None
        return response.content.decode("utf-8", errors="replace")

    def branch_exists(self, branch: str) -> bool:
        """Whether the branch exists."""
        try:
            self._request("GET", f"/repository/branches/{quote(branch, safe='')}")
        except GitLabNotFoundError:
            return False
        return True

    def delete_branch(self, branch: str) -> None:
        """Delete a branch; one that is already gone is fine."""
        with contextlib.suppress(GitLabNotFoundError):
            self._request("DELETE", f"/repository/branches/{quote(branch, safe='')}")

    def create_commit(
        self,
        branch: str,
        message: str,
        actions: list[dict[str, str]],
        start_branch: str | None = None,
        *,
        force: bool = False,
    ) -> dict:
        """Commit file actions (create, update, delete) to ``branch`` in one commit.

        With ``start_branch`` the branch is created from it; with ``force`` too, an
        existing branch is replaced by the new commit on top of ``start_branch``.
        """
        body: dict[str, Any] = {"branch": branch, "commit_message": message, "actions": actions}
        if start_branch:
            body["start_branch"] = start_branch
        if force:
            body["force"] = True
        return self._request("POST", "/repository/commits", json=body).json()

    def list_merge_requests(self, source_branch: str, target_branch: str) -> list[dict]:
        """Merge requests from ``source_branch`` into ``target_branch``, newest first."""
        return self._paginated(
            "/merge_requests",
            {
                "source_branch": source_branch,
                "target_branch": target_branch,
                "state": "all",
                "order_by": "created_at",
                "sort": "desc",
            },
        )

    def list_open_merge_requests(self, target_branch: str) -> list[dict]:
        """Open merge requests into ``target_branch``, newest first."""
        return self._paginated(
            "/merge_requests",
            {
                "target_branch": target_branch,
                "state": "opened",
                "order_by": "created_at",
                "sort": "desc",
            },
        )

    def close_merge_request(self, iid: int) -> dict:
        """Close a merge request without merging it."""
        return self._request("PUT", f"/merge_requests/{iid}", json={"state_event": "close"}).json()

    def get_merge_request(self, iid: int) -> dict:
        """One merge request of the project, by its IID."""
        return self._request("GET", f"/merge_requests/{iid}").json()

    def create_merge_request(
        self,
        source_branch: str,
        target_branch: str,
        title: str,
        description: str,
        labels: list[str],
    ) -> dict:
        """Open a merge request; its source branch is removed when it is merged."""
        body: dict[str, Any] = {
            "source_branch": source_branch,
            "target_branch": target_branch,
            "title": title,
            "description": description,
            "remove_source_branch": True,
        }
        if labels:
            body["labels"] = ",".join(labels)
        return self._request("POST", "/merge_requests", json=body).json()

    def list_branch_pipelines(self, ref: str, since: datetime) -> list[dict]:
        """Pipelines on ``ref`` created at or after ``since``, newest first."""
        query = {"ref": ref, "order_by": "id", "sort": "desc"}

        def older(pipeline: dict) -> bool:
            return bool(pipeline.get("created_at")) and _created(pipeline) < since

        return self._paginated("/pipelines", query, stop=older)

    def is_ancestor(self, ancestor: str, descendant: str) -> bool:
        """Whether commit ``ancestor`` is ``descendant`` or one of its ancestors."""
        if ancestor == descendant:
            return True
        response = self._request(
            "GET", "/repository/merge_base", params={"refs[]": [ancestor, descendant]}
        )
        return response.json().get("id") == ancestor


def _created(pipeline: dict) -> datetime:
    return datetime.fromisoformat(pipeline["created_at"].replace("Z", "+00:00"))


def _message(response: httpx.Response) -> str:
    try:
        body = response.json()
    except ValueError:
        return response.text[:200]
    if isinstance(body, dict):
        return str(body.get("message") or body.get("error") or body)[:300]
    return str(body)[:300]


def _literal(value: str) -> str:
    """Escape ``$`` so GitLab does not expand variable references in the value."""
    return value.replace("$", "$$")
