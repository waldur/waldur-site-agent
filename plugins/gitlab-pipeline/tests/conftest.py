"""Fixtures: a fake GitLab served through httpx.MockTransport, and a team-cluster offering."""

from __future__ import annotations

import json
import re
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
import pytest
from waldur_api_client.models.order_details import OrderDetails
from waldur_api_client.models.resource import Resource

from waldur_site_agent_gitlab_pipeline.backend import GitLabPipelineBackend
from waldur_site_agent_gitlab_pipeline.client import GitLabClient

RESOURCE_UUID = "11111111-1111-1111-1111-111111111111"
OFFERING_UUID = "22222222-2222-2222-2222-222222222222"
ORDER_UUID = "33333333-3333-3333-3333-333333333333"

PAYLOAD = (
    '{{ {"client_id": params.client_id, "team_name": params.team_name, '
    '"worker_count": params.worker_count, "worker_flavor": params.worker_flavor} | tojson }}'
)


class FakeGitLab:
    """Just enough of the GitLab API v4 for one project."""

    def __init__(self) -> None:
        self.pipelines: dict[int, dict[str, Any]] = {}
        self.created: list[dict[str, Any]] = []
        self.played: list[int] = []
        self.cancelled: list[int] = []
        self.artifacts: dict[tuple[int, str], bytes] = {}
        self.variables_forbidden = False
        # The token's user; pipelines of other users hide their variables from it.
        self.token_user_id = 7
        # The status filter of each pipeline listing; None for an unfiltered one.
        self.listings: list[str | None] = []
        self.down = False
        self.rate_limited = False
        self.play_forbidden = False
        # Pipelines deleted after they were listed: their variables answer 404.
        self.variables_gone: set[int] = set()
        # Pipelines whose variables were asked for, in order.
        self.variables_read: list[int] = []
        # Jobs a new pipeline gets: (name, status, stage) -- "manual" ones wait to be played.
        self.new_pipeline_jobs: list[tuple[str, str, str]] = []
        self._next_id = 100
        self._next_job = 1000

    def add_pipeline(
        self,
        status: str,
        variables: dict[str, str] | None = None,
        jobs: list[tuple[str, str, str]] | None = None,
        age_minutes: int = 1,
        user_id: int = 7,
    ) -> dict[str, Any]:
        self._next_id += 1
        pipeline_id = self._next_id
        created_at = datetime.now(timezone.utc) - timedelta(minutes=age_minutes)
        pipeline = {
            "id": pipeline_id,
            "status": status,
            "ref": "main",
            "source": "api",
            "web_url": f"https://gitlab.example/p/-/pipelines/{pipeline_id}",
            "created_at": created_at.isoformat().replace("+00:00", "Z"),
            "variables": dict(variables or {}),
            "jobs": [self._job(name, job_status, stage) for name, job_status, stage in jobs or []],
            "bridges": [],
            "user": {"id": user_id},
        }
        self.pipelines[pipeline_id] = pipeline
        return pipeline

    def _job(self, name: str, status: str, stage: str) -> dict[str, Any]:
        self._next_job += 1
        return {"id": self._next_job, "name": name, "status": status, "stage": stage}

    def __call__(self, request: httpx.Request) -> httpx.Response:  # noqa: C901, PLR0911
        if self.down:
            raise httpx.ConnectError("down", request=request)
        if self.rate_limited:
            return httpx.Response(429, json={"message": "Retry later"})
        path = request.url.raw_path.decode().split("?")[0]
        if path == "/api/v4/user":
            return httpx.Response(200, json={"id": self.token_user_id, "username": "agent-bot"})
        prefix = "/api/v4/projects/group%2Fprovisioning"
        assert path.startswith(prefix), path
        path = path[len(prefix):].rstrip("/")
        method = request.method
        if method == "GET" and path == "":
            return httpx.Response(200, json={"id": 26, "path_with_namespace": "group/provisioning"})
        if method == "POST" and path == "/pipeline":
            body = json.loads(request.content)
            self.created.append(body)
            pipeline = self.add_pipeline(
                "created",
                {item["key"]: item["value"] for item in body["variables"]},
                self.new_pipeline_jobs,
                age_minutes=0,
            )
            return httpx.Response(201, json=_public(pipeline))
        if method == "GET" and path == "/pipelines":
            status = request.url.params.get("status")
            self.listings.append(status)
            found = [
                p
                for p in sorted(self.pipelines.values(), key=lambda p: p["id"], reverse=True)
                if status is None or p["status"] == status
            ]
            page = int(request.url.params.get("page", "1"))
            per_page = int(request.url.params.get("per_page", "20"))
            chunk = found[(page - 1) * per_page : page * per_page]
            headers = {"x-next-page": str(page + 1) if page * per_page < len(found) else ""}
            return httpx.Response(200, json=[_public(p) for p in chunk], headers=headers)
        if match := re.fullmatch(r"/pipelines/(\d+)(/\w+)?", path):
            pipeline = self.pipelines.get(int(match.group(1)))
            if pipeline is None:
                return httpx.Response(404, json={"message": "404 Not found"})
            tail = match.group(2)
            if method == "GET" and tail is None:
                return httpx.Response(200, json=_public(pipeline))
            if method == "GET" and tail == "/variables":
                self.variables_read.append(pipeline["id"])
                if self.variables_forbidden or pipeline["user"]["id"] != self.token_user_id:
                    return httpx.Response(403, json={"message": "403 Forbidden"})
                if pipeline["id"] in self.variables_gone:
                    return httpx.Response(404, json={"message": "404 Not found"})
                return httpx.Response(
                    200, json=[{"key": k, "value": v} for k, v in pipeline["variables"].items()]
                )
            if method == "GET" and tail == "/jobs":
                return httpx.Response(200, json=pipeline["jobs"])
            if method == "GET" and tail == "/bridges":
                return httpx.Response(200, json=pipeline["bridges"])
            if method == "POST" and tail == "/cancel":
                self.cancelled.append(pipeline["id"])
                pipeline["status"] = "canceled"
                return httpx.Response(200, json=_public(pipeline))
        if match := re.fullmatch(r"/jobs/(\d+)/play", path):
            job_id = int(match.group(1))
            if self.play_forbidden:
                return httpx.Response(403, json={"message": "403 Forbidden"})
            self.played.append(job_id)
            for pipeline in self.pipelines.values():
                for job in pipeline["jobs"]:
                    if job["id"] == job_id:
                        job["status"] = "pending"
                        pipeline["status"] = "running"
            return httpx.Response(200, json={"id": job_id, "status": "pending"})
        if match := re.fullmatch(r"/jobs/(\d+)/artifacts/(.+)", path):
            content = self.artifacts.get((int(match.group(1)), match.group(2)))
            if content is None:
                return httpx.Response(404, json={"message": "404 File Not Found"})
            return httpx.Response(200, content=content)
        return httpx.Response(404, json={"message": f"no route {method} {path}"})


def _public(pipeline: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in pipeline.items() if k not in ("variables", "jobs", "bridges")}


def offering_settings(**overrides: Any) -> dict[str, Any]:  # noqa: ANN401
    """Settings shaped like a team-cluster offering."""
    settings: dict[str, Any] = {
        "gitlab_url": "https://gitlab.example",
        "gitlab_token": "glpat-test",
        "project": "group/provisioning",
        "ref": "main",
        "resource_id": "{{ params.client_id }}/{{ params.team_name }}",
        "params": {
            "client_id": {
                "value": "{{ resource.customer_slug }}",
                "frozen": True,
                "required": True,
                "pattern": "[a-z0-9]([a-z0-9-]*[a-z0-9])?",
            },
            "team_name": {
                "value": "{{ resource.slug }}",
                "frozen": True,
                "required": True,
                "pattern": "[a-z0-9]([a-z0-9-]*[a-z0-9])?",
                "reserved": ["shared", "global", "system"],
            },
            "worker_flavor": {
                "value": "{{ resource.options.worker_flavor | default(resource.attributes.worker_flavor) }}",
                "required": True,
            },
            "worker_count": {
                "value": (
                    "{{ resource.options.worker_count "
                    "| default(resource.attributes.worker_count) | default(1) }}"
                ),
                "type": "int",
                "allow_decrease": False,
            },
        },
        "concurrency_key": "{{ params.client_id }}",
        "common_variables": {"WALDUR_SOURCE": "api", "WALDUR_TRIGGER_TYPE": "cluster"},
        "operations": {
            "create": {
                "variables": {"ACTION": "apply", "WALDUR_PAYLOAD": PAYLOAD},
                "play_jobs": ["cluster-setup"],
            },
            "update": {
                "variables": {"ACTION": "apply", "WALDUR_PAYLOAD": PAYLOAD},
                "play_jobs": ["cluster-setup"],
            },
            "terminate": {
                "variables": {
                    "ACTION": "destroy",
                    "CONFIRM_DESTROY": "true",
                    "WALDUR_PAYLOAD": (
                        '{{ {"client_id": params.client_id, '
                        '"team_name": params.team_name} | tojson }}'
                    ),
                },
            },
        },
    }
    settings.update(overrides)
    return settings


def make_resource(**fields: Any) -> Resource:  # noqa: ANN401
    data: dict[str, Any] = {
        "uuid": RESOURCE_UUID,
        "name": "Data Team",
        "slug": "data-team",
        "customer_slug": "acme",
        "customer_name": "Acme",
        "project_slug": "platform",
        "offering_uuid": OFFERING_UUID,
        "attributes": {"worker_flavor": "4vcpu-12gb", "worker_count": 2},
        "limits": {},
        "options": {},
        "backend_id": "",
        "backend_metadata": {},
        "state": "Creating",
    }
    data.update(fields)
    return Resource.from_dict(data)


def make_order(**fields: Any) -> OrderDetails:  # noqa: ANN401
    data: dict[str, Any] = {
        "uuid": ORDER_UUID,
        "type": "Create",
        "state": "pending-provider",
        "marketplace_resource_uuid": RESOURCE_UUID,
        "backend_id": "",
        "attributes": {},
    }
    data.update(fields)
    return OrderDetails.from_dict(data)


@pytest.fixture()
def gitlab() -> FakeGitLab:
    return FakeGitLab()


@pytest.fixture()
def make_backend(gitlab):
    def factory(**overrides: Any) -> GitLabPipelineBackend:  # noqa: ANN401
        backend = GitLabPipelineBackend(offering_settings(**overrides), {})
        backend.gitlab = GitLabClient(
            "https://gitlab.example",
            "glpat-test",
            "group/provisioning",
            transport=httpx.MockTransport(gitlab),
        )
        backend._sleep = lambda _seconds: None
        return backend

    return factory


@pytest.fixture()
def backend(make_backend) -> GitLabPipelineBackend:
    return make_backend()
