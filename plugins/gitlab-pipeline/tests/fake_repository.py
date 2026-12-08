"""A fake GitLab project with a repository and merge requests, for the merge request backend."""

from __future__ import annotations

import json
import re
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import unquote

import httpx

from .conftest import FakeGitLab


def _now(minutes_ago: float = 0) -> str:
    moment = datetime.now(timezone.utc) - timedelta(minutes=minutes_ago)
    return moment.isoformat().replace("+00:00", "Z")


class FakeRepository(FakeGitLab):
    """One project: a main branch with a linear history, feature branches, merge requests."""

    def __init__(self) -> None:
        super().__init__()
        self.main_files: dict[str, str] = {}
        self.history: list[str] = ["c0000"]  # commits on main, oldest first
        self.branches: dict[str, dict[str, Any]] = {}
        self.commits: list[dict[str, Any]] = []
        self.merge_requests: dict[int, dict[str, Any]] = {}
        self._next_iid = 0
        self._next_sha = 0

    # -------------------------------------------------------------- test controls

    def new_sha(self) -> str:
        self._next_sha += 1
        return f"c{self._next_sha:04d}"

    def merge(self, iid: int, method: str = "merge", minutes_ago: float = 0) -> str:
        """Merge like GitLab does; returns the commit that lands on main."""
        mr = self.merge_requests[iid]
        branch = self.branches.pop(mr["source_branch"])
        self.main_files = dict(branch["files"])
        if method == "ff":
            landed = branch["head"]
        elif method == "squash":
            landed = self.new_sha()
            mr["squash_commit_sha"] = landed
        else:
            landed = self.new_sha()
            mr["merge_commit_sha"] = landed
        self.history.append(landed)
        mr.update(state="merged", merged_at=_now(minutes_ago))
        return landed

    def close(self, iid: int) -> None:
        self.merge_requests[iid]["state"] = "closed"

    def push_to_main(self, files: dict[str, str]) -> str:
        """Someone else's change lands on main."""
        self.main_files.update(files)
        sha = self.new_sha()
        self.history.append(sha)
        return sha

    def deploy(
        self,
        status: str,
        sha: str | None = None,
        jobs: list[tuple[str, str, str]] | None = None,
        minutes_ago: float = 0,
    ) -> dict[str, Any]:
        """A pipeline on main for ``sha`` (the head of main by default)."""
        pipeline = self.add_pipeline(status, jobs=jobs)
        pipeline.update(
            sha=sha or self.history[-1], source="push", created_at=_now(minutes_ago)
        )
        return pipeline

    # -------------------------------------------------------------- the API

    def __call__(self, request: httpx.Request) -> httpx.Response:  # noqa: C901, PLR0911, PLR0912
        raw = request.url.raw_path.decode().split("?")[0]
        prefix = "/api/v4/projects/group%2Fprovisioning"
        path = raw[len(prefix):].rstrip("/") if raw.startswith(prefix) else ""
        method = request.method
        if match := re.fullmatch(r"/repository/files/([^/]+)/raw", path):
            ref = request.url.params["ref"]
            files = self.main_files if ref == "main" else self.branches.get(ref, {}).get("files")
            content = (files or {}).get(unquote(match.group(1)))
            if content is None:
                return httpx.Response(404, json={"message": "404 File Not Found"})
            return httpx.Response(200, content=content.encode())
        if match := re.fullmatch(r"/repository/branches/([^/]+)", path):
            if method == "DELETE":
                if self.branches.pop(unquote(match.group(1)), None) is None:
                    return httpx.Response(404, json={"message": "404 Branch Not Found"})
                return httpx.Response(204)
            if unquote(match.group(1)) in self.branches or unquote(match.group(1)) == "main":
                return httpx.Response(200, json={"name": unquote(match.group(1))})
            return httpx.Response(404, json={"message": "404 Branch Not Found"})
        if method == "POST" and path == "/repository/commits":
            return self._commit(json.loads(request.content))
        if method == "GET" and path == "/repository/merge_base":
            first, second = request.url.params.get_list("refs[]")
            if first in self.history and second in self.history:
                older = min(self.history.index(first), self.history.index(second))
                return httpx.Response(200, json={"id": self.history[older]})
            return httpx.Response(200, json={"id": "c0000"})
        if method == "GET" and path == "/merge_requests":
            params = request.url.params
            found = [
                mr
                for mr in sorted(self.merge_requests.values(), key=lambda m: m["iid"], reverse=True)
                if mr["source_branch"] == params.get("source_branch", mr["source_branch"])
                and mr["target_branch"] == params["target_branch"]
                and params.get("state", "all") in ("all", mr["state"])
            ]
            return httpx.Response(200, json=found, headers={"x-next-page": ""})
        if method == "POST" and path == "/merge_requests":
            return self._open(json.loads(request.content))
        if match := re.fullmatch(r"/merge_requests/(\d+)", path):
            mr = self.merge_requests.get(int(match.group(1)))
            if mr is None:
                return httpx.Response(404, json={"message": "404 Not found"})
            if method == "PUT" and json.loads(request.content).get("state_event") == "close":
                self.close(mr["iid"])
            return httpx.Response(200, json=mr)
        return super().__call__(request)

    def _commit(self, body: dict[str, Any]) -> httpx.Response:
        name = body["branch"]
        start = body.get("start_branch")
        if name in self.branches and start and not body.get("force"):
            return httpx.Response(400, json={"message": f"A branch called '{name}' already exists"})
        files = dict(self.main_files if start == "main" else self.branches[name]["files"])
        for action in body["actions"]:
            path = action["file_path"]
            exists = path in files
            if action["action"] == "create" and exists:
                return httpx.Response(400, json={"message": "A file with this name already exists"})
            if action["action"] in ("update", "delete") and not exists:
                return httpx.Response(400, json={"message": "A file with this name doesn't exist"})
            if action["action"] == "delete":
                del files[path]
            else:
                files[path] = action["content"]
        sha = self.new_sha()
        self.branches[name] = {"files": files, "head": sha}
        self.commits.append({"id": sha, **body})
        return httpx.Response(201, json={"id": sha, "message": body["commit_message"]})

    def _open(self, body: dict[str, Any]) -> httpx.Response:
        source = body["source_branch"]
        if source not in self.branches:
            return httpx.Response(400, json={"message": "Source branch does not exist"})
        if any(
            mr["source_branch"] == source
            and mr["state"] == "opened"
            and mr["source_project_id"] == mr["target_project_id"]
            for mr in self.merge_requests.values()
        ):
            return httpx.Response(409, json={"message": "Another open merge request already exists"})
        self._next_iid += 1
        iid = self._next_iid
        mr = {
            "iid": iid,
            "state": "opened",
            "source_branch": source,
            "target_branch": body["target_branch"],
            "source_project_id": 1,
            "target_project_id": 1,
            "title": body["title"],
            "description": body.get("description", ""),
            "labels": [label for label in body.get("labels", "").split(",") if label],
            "web_url": f"https://gitlab.example/p/-/merge_requests/{iid}",
            "sha": self.branches[source]["head"],
            "merge_commit_sha": None,
            "squash_commit_sha": None,
            "created_at": _now(),
            "merged_at": None,
        }
        self.merge_requests[iid] = mr
        return httpx.Response(201, json=mr)
