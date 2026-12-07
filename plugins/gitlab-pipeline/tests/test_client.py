"""The GitLab client's view of in-flight pipelines."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import httpx
import pytest
from waldur_site_agent.backend.exceptions import BackendNotReadyError
from waldur_site_agent_gitlab_pipeline.client import GitLabClient

from .conftest import FakeGitLab


@pytest.fixture()
def client(gitlab: FakeGitLab) -> GitLabClient:
    return GitLabClient(
        "https://gitlab.example",
        "glpat-test",
        "group/provisioning",
        transport=httpx.MockTransport(gitlab),
    )


def test_recent_pipelines_are_read_in_one_snapshot(client, gitlab):
    """One request: a pipeline between running and manual cannot fall between two queries."""
    waiting = gitlab.add_pipeline("manual")
    running = gitlab.add_pipeline("running")
    gitlab.add_pipeline("success")

    active = client.list_active_pipelines("main")

    assert [p["id"] for p in active] == [running["id"], waiting["id"]]
    assert gitlab.listings == [None]


def test_active_pipelines_older_than_the_first_page_are_found_by_status(client, gitlab):
    old_waiting = gitlab.add_pipeline("manual")
    for _ in range(100):
        gitlab.add_pipeline("success")
    new_running = gitlab.add_pipeline("running")

    active = client.list_active_pipelines("main")

    assert [p["id"] for p in active] == [new_running["id"], old_waiting["id"]]
    assert gitlab.listings[0] is None
    assert "manual" in gitlab.listings


def test_manual_pipelines_older_than_the_limit_are_not_listed(client, gitlab):
    """A pipeline whose last job is a blocking manual one stays manual for good."""
    ancient = gitlab.add_pipeline("manual", age_minutes=600)
    old_running = gitlab.add_pipeline("running", age_minutes=500)
    stale = gitlab.add_pipeline("manual", age_minutes=300)
    young_manual = gitlab.add_pipeline("manual", age_minutes=30)
    for _ in range(100):
        gitlab.add_pipeline("success")

    active = client.list_active_pipelines(
        "main", manual_since=datetime.now(timezone.utc) - timedelta(minutes=240)
    )

    assert [p["id"] for p in active] == [young_manual["id"], old_running["id"]]
    assert {ancient["id"], stale["id"]}.isdisjoint(p["id"] for p in active)


def test_a_listing_cut_at_the_page_limit_is_logged(client, gitlab, monkeypatch, caplog):
    monkeypatch.setattr("waldur_site_agent_gitlab_pipeline.client._MAX_PAGES", 1)
    for _ in range(150):
        gitlab.add_pipeline("running")

    with caplog.at_level("WARNING"):
        active = client.list_active_pipelines("main")

    assert len(active) == 100
    assert "the older ones are not read" in caplog.text


def test_variable_values_reach_the_jobs_literally(client, gitlab):
    """GitLab expands $NAME in pipeline variables; a $ in a resource name must not."""
    pipeline = client.create_pipeline("main", {"WALDUR_CONTEXT": '{"name": "${DEPLOY_TOKEN} $x"}'})

    sent = gitlab.created[0]["variables"][0]["value"]
    assert sent == '{"name": "$${DEPLOY_TOKEN} $$x"}'
    assert client.get_pipeline_variables(pipeline["id"]) == {
        "WALDUR_CONTEXT": '{"name": "${DEPLOY_TOKEN} $x"}'
    }


def test_a_rate_limit_is_retried_not_erred(client, gitlab):
    pipeline = gitlab.add_pipeline("running")
    gitlab.rate_limited = True

    with pytest.raises(BackendNotReadyError, match="429"):
        client.get_pipeline(pipeline["id"])
