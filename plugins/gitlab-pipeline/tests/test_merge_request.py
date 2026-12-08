"""The gitlab-merge-request backend: an order becomes a merge request, done when deployed."""

from __future__ import annotations

import json
from typing import Any
from unittest import mock

import httpx
import pytest
from pydantic import ValidationError
from waldur_site_agent.backend.exceptions import BackendError, OrderRejectedError

from waldur_site_agent_gitlab_pipeline.base import InvalidOrderError
from waldur_site_agent_gitlab_pipeline.client import GitLabClient, GitLabRequestError
from waldur_site_agent_gitlab_pipeline.merge_request import GitLabMergeRequestBackend
from waldur_site_agent_gitlab_pipeline.schemas import GitLabMergeRequestBackendSettingsSchema

from .conftest import ORDER_UUID, RESOURCE_UUID, make_order, make_resource
from .fake_repository import FakeRepository, _now

MODULE = "waldur_site_agent_gitlab_pipeline.base"
BRANCH = f"waldur/{RESOURCE_UUID}/{ORDER_UUID}"
VALUES = "clusters/acme/data-team/values.yaml"


def mr_settings(**overrides: Any) -> dict[str, Any]:  # noqa: ANN401
    settings: dict[str, Any] = {
        "gitlab_url": "https://gitlab.example",
        "gitlab_token": "glpat-test",
        "project": "group/provisioning",
        "target_branch": "main",
        "path_prefix": "clusters/",
        "resource_id": "{{ params.client_id }}/{{ params.team_name }}",
        "params": {
            "client_id": {"value": "{{ resource.customer_slug }}", "frozen": True,
                          "required": True, "pattern": "[a-z0-9]([a-z0-9-]*[a-z0-9])?"},
            "team_name": {"value": "{{ resource.slug }}", "frozen": True, "required": True,
                          "pattern": "[a-z0-9]([a-z0-9-]*[a-z0-9])?"},
            "worker_count": {"value": "{{ resource.options.worker_count "
                                      "| default(resource.attributes.worker_count) | default(1) }}",
                             "type": "int", "allow_decrease": False},
        },
        "files": [
            {"path": "clusters/{{ params.client_id }}/{{ params.team_name }}/values.yaml",
             "content": "team: {{ params.team_name | tojson }}\nworkers: {{ params.worker_count }}"},
        ],
        "operations": {
            "create": {"title": "Add cluster {{ resource_id }}", "labels": ["waldur"],
                       "description": "Ordered in Waldur: {{ order.uuid }}"},
            "update": {"title": "Resize cluster {{ resource_id }}"},
            "terminate": {"title": "Remove cluster {{ resource_id }}"},
        },
        "outputs": {"job": "publish", "format": "json",
                    "artifact_path": "outputs/{{ params.client_id }}-{{ params.team_name }}.json",
                    "endpoints": [{"name": "Kubernetes API", "url": "https://{{ outputs.api }}"}]},
    }
    settings.update(overrides)
    return settings


@pytest.fixture()
def repo() -> FakeRepository:
    return FakeRepository()


@pytest.fixture()
def make_mr_backend(repo):
    def factory(**overrides: Any) -> GitLabMergeRequestBackend:  # noqa: ANN401
        backend = GitLabMergeRequestBackend(mr_settings(**overrides), {})
        backend.gitlab = GitLabClient(
            "https://gitlab.example", "glpat-test", "group/provisioning",
            transport=httpx.MockTransport(repo),
        )
        backend.waldur_rest_client = None
        return backend

    return factory


@pytest.fixture()
def backend(make_mr_backend) -> GitLabMergeRequestBackend:
    return make_mr_backend()


def creating(**fields: Any):  # noqa: ANN401, ANN201
    order = make_order(state="executing", **fields.pop("order", {}))
    return make_resource(creation_order=order.to_dict(), **fields)


def created(**fields: Any):  # noqa: ANN401, ANN201
    fields.setdefault("backend_id", "acme/data-team")
    fields.setdefault("state", "OK")
    fields.setdefault(
        "backend_metadata", {"frozen_params": {"client_id": "acme", "team_name": "data-team"}}
    )
    return make_resource(**fields)


def terminating(**fields: Any):  # noqa: ANN401, ANN201
    order = make_order(type="Terminate", state="executing")
    return created(state="Terminating", order_in_progress=order.to_dict(), **fields)


# ---------------------------------------------------------------------- settings


@pytest.mark.parametrize("prefix", ["./x/", "a//b/", "a\\b/", "../x/", "/x/", "/", "a/\x7f/"])
def test_path_prefix_must_be_a_plain_directory(prefix):
    with pytest.raises(ValidationError, match="plain relative directory"):
        GitLabMergeRequestBackendSettingsSchema(**mr_settings(path_prefix=prefix))


@pytest.mark.parametrize("prefix", ["a//b/", "x.lock/", "a@{b/", "a..b/", ".x/", "a/.b/", "a b/"])
def test_branch_prefix_must_make_valid_branch_names(prefix):
    with pytest.raises(ValidationError, match="not a valid git branch name prefix"):
        GitLabMergeRequestBackendSettingsSchema(**mr_settings(branch_prefix=prefix))


def test_paths_must_stay_under_a_relative_prefix():
    for prefix in ("/etc/", "clusters/../"):
        with pytest.raises(ValidationError, match="path_prefix"):
            GitLabMergeRequestBackendSettingsSchema.model_validate(mr_settings(path_prefix=prefix))
    assert GitLabMergeRequestBackendSettingsSchema.model_validate(
        mr_settings(path_prefix="clusters")
    ).path_prefix == "clusters/"


def test_create_is_required_and_pipeline_settings_are_refused():
    with pytest.raises(ValidationError, match="operations.create is required"):
        GitLabMergeRequestBackendSettingsSchema.model_validate(
            mr_settings(operations={"update": {"title": "x"}})
        )
    with pytest.raises(ValidationError, match="concurrency_key"):
        GitLabMergeRequestBackendSettingsSchema.model_validate(mr_settings(concurrency_key="x"))


def test_a_broken_template_is_refused_at_start():
    with pytest.raises(ValueError, match=r"files\[0\].content"):
        GitLabMergeRequestBackend(
            mr_settings(files=[{"path": "clusters/a", "content": "{{ oops"}]), {}
        )


# ---------------------------------------------------------------------- create


def test_create_opens_one_merge_request_with_one_commit(backend, repo):
    info = backend.create_resource_with_id(creating(), "")

    assert info.backend_id == "acme/data-team"
    assert info.pending_order_id == "create:merge-request:1"
    assert len(repo.commits) == 1
    commit = repo.commits[0]
    assert commit["branch"] == BRANCH
    assert commit["start_branch"] == "main"
    assert commit["commit_message"] == "Add cluster acme/data-team"
    assert commit["actions"] == [{
        "action": "create", "file_path": VALUES, "encoding": "text",
        "content": 'team: "data-team"\nworkers: 2\n',
    }]
    mr = repo.merge_requests[1]
    assert (mr["source_branch"], mr["target_branch"]) == (BRANCH, "main")
    assert mr["title"] == "Add cluster acme/data-team"
    assert mr["description"] == f"Ordered in Waldur: {ORDER_UUID}"
    assert mr["labels"] == ["waldur"]
    assert repo.main_files == {}


def test_nothing_about_the_merge_request_is_recorded_where_consumers_read(backend, repo):
    info = backend.create_resource_with_id(creating(), "")

    text = json.dumps(info.backend_metadata)
    assert info.backend_metadata == {
        "frozen_params": {"client_id": "acme", "team_name": "data-team"}
    }
    assert "merge_requests" not in text
    assert "group/provisioning" not in text


def test_frozen_params_are_stored_before_the_commit(backend, repo):
    backend.waldur_rest_client = mock.Mock()
    with (
        mock.patch(f"{MODULE}.marketplace_provider_resources_list") as listing,
        mock.patch(f"{MODULE}.marketplace_provider_resources_set_backend_metadata") as metadata,
    ):
        listing.sync_all.return_value = []
        metadata.sync.side_effect = RuntimeError("Waldur is down")
        with pytest.raises(RuntimeError):
            backend.create_resource_with_id(creating(), "")
    assert repo.commits == []
    assert repo.merge_requests == {}


def test_a_path_outside_the_prefix_rejects_the_pending_order(make_mr_backend, repo):
    backend = make_mr_backend(files=[{"path": "clusters/{{ resource.name }}.yaml", "content": "x"}])
    client = mock.Mock()
    with mock.patch(f"{MODULE}.marketplace_provider_resources_retrieve") as retrieve:
        for name in ("../../ci/.gitlab-ci", "a//b", "./x", "a\nb"):
            retrieve.sync.return_value = make_resource(name=name)
            with pytest.raises(OrderRejectedError, match="not a plain path") as error:
                backend.evaluate_pending_order(make_order(), client)
            # The reason reaches the consumer: no rendered path, no offering directory.
            assert "clusters/" not in str(error.value)
            assert name not in str(error.value)
    assert repo.commits == []


def test_an_approved_order_with_a_bad_path_errs_and_pushes_nothing(make_mr_backend, repo):
    backend = make_mr_backend(files=[{"path": "{{ resource.name }}", "content": "x"}])

    with pytest.raises(InvalidOrderError, match="not a plain path"):
        backend.create_resource_with_id(creating(name="README.md"), "")
    assert repo.commits == []


def test_two_files_rendering_the_same_path_are_refused(make_mr_backend, repo):
    same = {"path": "clusters/{{ resource.slug }}.yaml", "content": "x"}
    backend = make_mr_backend(files=[same, same])

    with pytest.raises(InvalidOrderError, match="render the same path"):
        backend.create_resource_with_id(creating(), "")


# ---------------------------------------------------------------------- update and terminate


def test_update_commits_only_what_changed(backend, repo):
    repo.main_files[VALUES] = 'team: "data-team"\nworkers: 2\n'
    order = make_order(type="Update", attributes={"new_options": {"worker_count": 3}})

    pending = backend.update_resource(created(options={"worker_count": 2}), order)

    assert pending == "update:merge-request:1"
    assert repo.commits[0]["actions"] == [{
        "action": "update", "file_path": VALUES, "encoding": "text",
        "content": 'team: "data-team"\nworkers: 3\n',
    }]


def test_an_update_that_changes_no_file_is_done_without_a_merge_request(backend, repo):
    repo.main_files[VALUES] = 'team: "data-team"\nworkers: 2\n'
    order = make_order(type="Update", attributes={"new_options": {"worker_count": 2}})

    assert backend.update_resource(created(options={"worker_count": 2}), order) is None
    assert repo.commits == []
    assert repo.merge_requests == {}


def test_a_file_stored_with_crlf_line_endings_is_not_a_change(backend, repo):
    repo.main_files[VALUES] = 'team: "data-team"\r\nworkers: 2\r\n'
    order = make_order(type="Update", attributes={"new_options": {"worker_count": 2}})

    assert backend.update_resource(created(options={"worker_count": 2}), order) is None
    assert repo.merge_requests == {}


def test_update_rules_apply(backend, repo):
    order = make_order(type="Update", attributes={"new_options": {"worker_count": 1}})

    with pytest.raises(InvalidOrderError, match="worker_count cannot be decreased"):
        backend.update_resource(created(options={"worker_count": 2}), order)
    assert repo.commits == []


def test_terminate_deletes_the_resources_files(backend, repo):
    repo.main_files[VALUES] = "workers: 2\n"
    repo.main_files["clusters/acme/other/values.yaml"] = "workers: 1\n"

    pending = backend.delete_resource(terminating())

    assert pending == "terminate:merge-request:1"
    assert repo.commits[0]["actions"] == [{"action": "delete", "file_path": VALUES}]
    assert repo.merge_requests[1]["title"] == "Remove cluster acme/data-team"


def test_terminate_of_files_never_merged_is_done_at_once(backend, repo):
    assert backend.delete_resource(terminating()) is None
    assert repo.merge_requests == {}


# ---------------------------------------------------------------------- following the order


def test_an_open_merge_request_keeps_the_order_waiting(backend, repo):
    pending = backend.create_resource_with_id(creating(), "").pending_order_id

    assert backend.check_pending_order(pending) is False


def test_a_closed_merge_request_errs_the_order_without_its_details(backend, repo):
    pending = backend.create_resource_with_id(creating(), "").pending_order_id
    repo.close(1)

    with pytest.raises(BackendError, match="closed without being merged") as error:
        backend.check_pending_order(pending)
    assert "gitlab.example" not in str(error.value)
    assert "Add cluster" not in str(error.value)


def test_a_merge_as_the_merge_timeout_runs_out_is_followed(make_mr_backend, repo):
    backend = make_mr_backend(merge_timeout_minutes=60)
    pending = backend.create_resource_with_id(creating(), "").pending_order_id
    repo.merge_requests[1]["created_at"] = "2020-01-01T00:00:00Z"

    def merged_meanwhile(iid):
        repo.merge(iid)
        return repo.merge_requests[iid]

    with mock.patch.object(backend.gitlab, "close_merge_request", side_effect=merged_meanwhile):
        assert backend.check_pending_order(pending) is False
    repo.deploy("success")
    assert backend.check_pending_order(pending) is True


def test_a_merge_timeout_errs_the_order(make_mr_backend, repo):
    backend = make_mr_backend(merge_timeout_minutes=60)
    pending = backend.create_resource_with_id(creating(), "").pending_order_id
    repo.merge_requests[1]["created_at"] = "2020-01-01T00:00:00Z"

    with pytest.raises(BackendError, match="not merged within 60 minutes"):
        backend.check_pending_order(pending)


@pytest.mark.parametrize("method", ["merge", "squash", "ff"])
def test_the_order_is_done_when_the_deployment_of_the_merge_succeeds(backend, repo, method):
    pending = backend.create_resource_with_id(creating(), "").pending_order_id
    landed = repo.merge(1, method)

    assert backend.check_pending_order(pending) is False  # merged, no deployment yet
    repo.deploy("running", landed)
    assert backend.check_pending_order(pending) is False
    repo.pipelines[max(repo.pipelines)]["status"] = "success"
    assert backend.check_pending_order(pending) is True


def test_pipelines_from_before_the_merge_do_not_count(backend, repo):
    pending = backend.create_resource_with_id(creating(), "").pending_order_id
    repo.deploy("success", minutes_ago=30)
    repo.merge(1)

    assert backend.check_pending_order(pending) is False


def test_a_redundant_pipeline_cancelled_for_a_later_merge_still_deploys_the_change(backend, repo):
    pending = backend.create_resource_with_id(creating(), "").pending_order_id
    landed = repo.merge(1)
    repo.deploy("canceled", landed)
    later = repo.push_to_main({"clusters/acme/other/values.yaml": "workers: 1\n"})
    repo.deploy("success", later)

    assert backend.check_pending_order(pending) is True


def test_a_pipeline_for_a_commit_without_the_change_does_not_count(backend, repo):
    before = repo.history[-1]
    pending = backend.create_resource_with_id(creating(), "").pending_order_id
    repo.merge(1)
    repo.deploy("success", before)

    assert backend.check_pending_order(pending) is False


def test_a_failed_deployment_errs_the_order_naming_its_jobs_not_its_url(backend, repo):
    pending = backend.create_resource_with_id(creating(), "").pending_order_id
    landed = repo.merge(1)
    repo.deploy("failed", landed, jobs=[("apply", "failed", "deploy"), ("lint", "success", "test")])

    with pytest.raises(BackendError, match="deployment of the change failed; failed: deploy/apply") as e:
        backend.check_pending_order(pending)
    assert "gitlab.example" not in str(e.value)


def test_a_deployment_waiting_at_a_manual_gate_is_still_running(backend, repo):
    pending = backend.create_resource_with_id(creating(), "").pending_order_id
    landed = repo.merge(1)
    gate = [("plan", "success", "plan"), ("approve", "manual", "gate"), ("apply", "created", "apply")]
    pipeline = repo.deploy("manual", landed, jobs=gate)

    assert backend.check_pending_order(pending) is False
    pipeline["jobs"] = [("plan", "success", "plan"), ("cleanup", "manual", "cleanup")]
    pipeline["jobs"] = [repo._job(*job) for job in pipeline["jobs"]]
    assert backend.check_pending_order(pending) is True


def test_no_deployment_within_the_timeout_errs_the_order(make_mr_backend, repo):
    backend = make_mr_backend(deployment_timeout_minutes=30)
    pending = backend.create_resource_with_id(creating(), "").pending_order_id
    repo.merge(1, minutes_ago=31)

    with pytest.raises(BackendError, match="No deployment of the change succeeded within 30"):
        backend.check_pending_order(pending)


# ---------------------------------------------------------------------- restarts and retries


def test_a_retried_order_follows_its_open_merge_request(backend, repo):
    backend.create_resource_with_id(creating(), "")

    info = backend.create_resource_with_id(creating(), "")

    assert info.pending_order_id == "create:merge-request:1"
    assert len(repo.commits) == 1
    assert len(repo.merge_requests) == 1


def test_a_branch_pushed_before_a_stop_gets_its_merge_request_and_no_second_commit(backend, repo):
    with mock.patch.object(backend.gitlab, "create_merge_request", side_effect=BackendError("x")):
        with pytest.raises(BackendError):
            backend.create_resource_with_id(creating(), "")
    assert len(repo.commits) == 1

    info = backend.create_resource_with_id(creating(), "")

    assert info.pending_order_id == "create:merge-request:1"
    assert len(repo.commits) == 1


def test_a_branch_pushed_before_a_stop_that_no_longer_matches_is_redone(backend, repo):
    with mock.patch.object(backend.gitlab, "create_merge_request", side_effect=BackendError("x")):
        with pytest.raises(BackendError):
            backend.create_resource_with_id(creating(), "")
    repo.branches[BRANCH]["files"][VALUES] = "stale\n"

    backend.create_resource_with_id(creating(), "")

    assert repo.commits[1]["force"] is True
    assert repo.branches[BRANCH]["files"][VALUES] != "stale\n"
    assert len(repo.merge_requests) == 1


def test_a_branch_pushed_before_a_stop_is_deleted_when_nothing_changes_any_more(backend, repo):
    order = make_order(type="Update", attributes={"new_options": {"worker_count": 3}})
    repo.main_files[VALUES] = 'team: "data-team"\nworkers: 2\n'
    with mock.patch.object(backend.gitlab, "create_merge_request", side_effect=BackendError("x")):
        with pytest.raises(BackendError):
            backend.update_resource(created(options={"worker_count": 3}), order)
    branch = next(iter(repo.branches))
    repo.main_files[VALUES] = 'team: "data-team"\nworkers: 3\n'  # landed some other way

    assert backend.update_resource(created(options={"worker_count": 3}), order) is None
    assert branch not in repo.branches
    assert repo.merge_requests == {}


def test_retry_after_the_merge_request_was_closed_opens_a_new_one(backend, repo):
    backend.create_resource_with_id(creating(), "")
    repo.close(1)
    repo.main_files["clusters/acme/other/values.yaml"] = "workers: 1\n"

    info = backend.create_resource_with_id(
        creating(order={"backend_id": "failed:create:merge-request:1"}), ""
    )

    assert info.pending_order_id == "create:merge-request:2"
    assert repo.commits[1]["force"] is True
    assert repo.commits[1]["start_branch"] == "main"
    assert repo.merge_requests[2]["state"] == "opened"


def test_retry_after_a_failed_deployment_waits_for_a_new_one(backend, repo):
    pending = backend.create_resource_with_id(creating(), "").pending_order_id
    landed = repo.merge(1)
    failed = repo.deploy("failed", landed)
    with pytest.raises(BackendError):
        backend.check_pending_order(pending)

    info = backend.create_resource_with_id(
        creating(order={"backend_id": f"failed:{pending}"}), ""
    )

    assert info.pending_order_id.startswith(f"create:merge-request:1:after:{failed['id']}:since:")
    assert len(repo.merge_requests) == 1
    assert repo.created == []
    assert backend.check_pending_order(info.pending_order_id) is False
    repo.deploy("success")
    assert backend.check_pending_order(info.pending_order_id) is True


def test_retry_after_a_failed_deployment_can_start_one(make_mr_backend, repo):
    backend = make_mr_backend(start_deployment_on_retry=True)
    pending = backend.create_resource_with_id(creating(), "").pending_order_id
    repo.deploy("failed", repo.merge(1))

    backend.create_resource_with_id(creating(order={"backend_id": f"failed:{pending}"}), "")

    assert len(repo.created) == 1
    assert repo.created[0]["ref"] == "main"


def test_retry_after_a_deployment_timeout_can_start_one(make_mr_backend, repo):
    backend = make_mr_backend(deployment_timeout_minutes=30, start_deployment_on_retry=True)
    pending = backend.create_resource_with_id(creating(), "").pending_order_id
    repo.merge(1, minutes_ago=31)
    with pytest.raises(BackendError, match="No deployment"):
        backend.check_pending_order(pending)

    backend.create_resource_with_id(creating(order={"backend_id": f"failed:{pending}"}), "")

    assert len(repo.created) == 1


def test_a_refused_deployment_start_says_what_was_refused(make_mr_backend, repo):
    backend = make_mr_backend(start_deployment_on_retry=True)
    pending = backend.create_resource_with_id(creating(), "").pending_order_id
    repo.deploy("failed", repo.merge(1))
    refused = GitLabRequestError("insufficient permission to run a pipeline on 'main'")

    with mock.patch.object(backend.gitlab, "create_pipeline", side_effect=refused):
        with pytest.raises(BackendError, match="while starting a deployment pipeline") as error:
            backend.create_resource_with_id(
                creating(order={"backend_id": f"failed:{pending}"}), ""
            )

    assert "main" not in str(error.value)


def test_retry_starts_one_when_the_newest_deployment_was_cancelled(make_mr_backend, repo):
    backend = make_mr_backend(start_deployment_on_retry=True)
    pending = backend.create_resource_with_id(creating(), "").pending_order_id
    landed = repo.merge(1)
    repo.deploy("failed", landed)
    repo.deploy("canceled", landed)

    backend.create_resource_with_id(creating(order={"backend_id": f"failed:{pending}"}), "")

    assert len(repo.created) == 1


def test_a_gitlab_clock_ahead_of_the_agent_does_not_fail_a_retry_at_once(backend, repo):
    pending = backend.create_resource_with_id(creating(), "").pending_order_id
    failed = repo.deploy("failed", repo.merge(1))
    failed["updated_at"] = _now(minutes_ago=-2)  # GitLab's clock runs 2 minutes ahead
    retried = backend.create_resource_with_id(
        creating(order={"backend_id": f"failed:{pending}"}), ""
    ).pending_order_id

    assert backend.check_pending_order(retried) is False
    failed.update(status="failed", updated_at=_now(minutes_ago=-3))  # its jobs failed again
    with pytest.raises(BackendError, match="deployment of the change failed"):
        backend.check_pending_order(retried)


def test_failed_jobs_retried_in_gitlab_count_again(backend, repo):
    pending = backend.create_resource_with_id(creating(), "").pending_order_id
    failed = repo.deploy("failed", repo.merge(1))
    after = f"{pending}:after:{failed['id']}"

    failed["status"] = "running"
    assert backend.check_pending_order(after) is False
    failed["status"] = "success"
    assert backend.check_pending_order(after) is True


def test_failed_jobs_retried_in_gitlab_that_fail_again_err_the_retried_order(backend, repo):
    pending = backend.create_resource_with_id(creating(), "").pending_order_id
    failed = repo.deploy("failed", repo.merge(1, minutes_ago=12), minutes_ago=10)
    failed["updated_at"] = failed["created_at"]
    retried = backend.create_resource_with_id(
        creating(order={"backend_id": f"failed:{pending}"}), ""
    ).pending_order_id

    failed["status"] = "running"
    assert backend.check_pending_order(retried) is False
    failed.update(status="failed", updated_at=_now(minutes_ago=-0.1))
    with pytest.raises(BackendError, match="deployment of the change failed"):
        backend.check_pending_order(retried)


def test_a_late_retry_of_a_failed_deployment_gets_its_full_time(make_mr_backend, repo):
    backend = make_mr_backend(deployment_timeout_minutes=30, start_deployment_on_retry=True)
    pending = backend.create_resource_with_id(creating(), "").pending_order_id
    repo.merge(1, minutes_ago=600)
    repo.deploy("failed", minutes_ago=590)

    retried = backend.create_resource_with_id(
        creating(order={"backend_id": f"failed:{pending}"}), ""
    ).pending_order_id

    started = repo.pipelines[max(repo.pipelines)]
    started.update(sha=repo.history[-1], status="pending")
    assert backend.check_pending_order(retried) is False
    started["status"] = "success"
    assert backend.check_pending_order(retried) is True


def test_a_running_deployment_started_late_is_not_timed_out(make_mr_backend, repo):
    backend = make_mr_backend(deployment_timeout_minutes=30)
    pending = backend.create_resource_with_id(creating(), "").pending_order_id
    repo.deploy("running", repo.merge(1, minutes_ago=45), minutes_ago=5)

    assert backend.check_pending_order(pending) is False


def test_a_retry_restarts_the_merge_timeout(make_mr_backend, repo):
    backend = make_mr_backend(merge_timeout_minutes=60)
    backend.create_resource_with_id(creating(), "")
    repo.merge_requests[1]["created_at"] = "2020-01-01T00:00:00Z"

    retried = backend.create_resource_with_id(
        creating(order={"backend_id": "failed:create:merge-request:1"}), ""
    ).pending_order_id

    assert backend.check_pending_order(retried) is False


def test_a_retry_started_twice_starts_one_deployment(make_mr_backend, repo):
    backend = make_mr_backend(start_deployment_on_retry=True)
    pending = backend.create_resource_with_id(creating(), "").pending_order_id
    repo.deploy("failed", repo.merge(1))
    order = creating(order={"backend_id": f"failed:{pending}"})

    first = backend.create_resource_with_id(order, "").pending_order_id
    repo.pipelines[max(repo.pipelines)].update(sha=repo.history[-1], source="api")
    second = backend.create_resource_with_id(order, "").pending_order_id  # backend ID not stored

    assert len(repo.created) == 1
    assert first.split(":since:")[0] == second.split(":since:")[0]


def test_a_merge_without_merged_at_still_times_out(make_mr_backend, repo):
    backend = make_mr_backend(deployment_timeout_minutes=30)
    pending = backend.create_resource_with_id(creating(), "").pending_order_id
    repo.merge(1)
    repo.merge_requests[1].update(merged_at=None, updated_at="2020-01-01T00:00:00Z")

    with pytest.raises(BackendError, match="No deployment of the change succeeded within 30"):
        backend.check_pending_order(pending)


# ---------------------------------------------------------------------- what may not happen


def test_a_create_does_not_take_over_a_file_that_exists(backend, repo):
    repo.main_files[VALUES] = 'team: "data-team"\nworkers: 2\n'  # another resource's, same content
    client = mock.Mock()

    with mock.patch(f"{MODULE}.marketplace_provider_resources_retrieve") as retrieve:
        retrieve.sync.return_value = creating()
        with pytest.raises(OrderRejectedError, match="already exists") as error:
            backend.evaluate_pending_order(make_order(), client)
    assert VALUES not in str(error.value)
    with pytest.raises(InvalidOrderError, match="already exists"):
        backend.create_resource_with_id(creating(), "")
    assert repo.commits == []


def test_a_merge_timeout_closes_the_merge_request(make_mr_backend, repo):
    backend = make_mr_backend(merge_timeout_minutes=60)
    pending = backend.create_resource_with_id(creating(), "").pending_order_id
    repo.merge_requests[1]["created_at"] = "2020-01-01T00:00:00Z"

    with pytest.raises(BackendError, match="not merged within 60 minutes"):
        backend.check_pending_order(pending)
    assert repo.merge_requests[1]["state"] == "closed"


def test_terminate_closes_the_resources_open_merge_requests(backend, repo):
    backend.create_resource_with_id(creating(), "")  # its create, never merged
    other = f"waldur/00000000-0000-0000-0000-000000000000/{ORDER_UUID}"
    repo.branches[other] = {"files": {}, "head": "c9999"}
    repo.merge_requests[7] = {**repo.merge_requests[1], "iid": 7, "source_branch": other}

    removal = make_order(type="Terminate", state="executing",
                         uuid="44444444-4444-4444-4444-444444444444")
    resource = created(state="Terminating", order_in_progress=removal.to_dict())

    assert backend.delete_resource(resource) is None  # no file on main to delete
    assert repo.merge_requests[1]["state"] == "closed"
    assert repo.merge_requests[7]["state"] == "opened"  # another resource's


def test_terminate_renders_paths_only(make_mr_backend, repo):
    backend = make_mr_backend(files=[{
        "path": "clusters/{{ params.client_id }}/{{ params.team_name }}/values.yaml",
        "content": "{{ order.attributes.missing.field }}",
    }])
    repo.main_files[VALUES] = "workers: 2\n"

    assert backend.delete_resource(terminating()) == "terminate:merge-request:1"


def test_quick_actions_in_the_description_are_escaped(make_mr_backend, repo):
    backend = make_mr_backend(operations={
        "create": {"title": "Add {{ resource_id }}", "description": "{{ resource.description }}"},
    })
    text = "Please\n/merge\n   /label ~x\n```\n/in code\n```"

    backend.create_resource_with_id(creating(description=text), "")

    assert repo.merge_requests[1]["description"] == (
        "Please\n\\/merge\n   \\/label ~x\n```\n\\/in code\n```"
    )


@pytest.mark.parametrize("text", [
    "```\n~~~\n```\n/target_branch evil",
    "x\n\n    ```\n/label ~x",
    "\t/draft",
])
def test_no_fence_trick_leaves_a_quick_action_unescaped(make_mr_backend, repo, text):
    backend = make_mr_backend(operations={
        "create": {"title": "Add {{ resource_id }}", "description": "{{ resource.description }}"},
    })

    backend.create_resource_with_id(creating(description=text), "")

    description = repo.merge_requests[1]["description"]
    assert not any(line.lstrip().startswith("/") for line in description.split("\n"))


def test_a_merge_request_from_a_fork_is_not_followed(backend, repo):
    backend.create_resource_with_id(creating(), "")
    repo.merge_requests[1].update(source_project_id=99, target_project_id=1)

    info = backend.create_resource_with_id(creating(), "")

    assert info.pending_order_id == "create:merge-request:2"


def test_gitlab_errors_reach_the_order_without_paths_or_the_project(backend, repo):
    pending = backend.create_resource_with_id(creating(), "").pending_order_id
    del repo.merge_requests[1]

    with pytest.raises(BackendError, match="the agent's log has the details") as error:
        backend.check_pending_order(pending)
    assert "group/provisioning" not in str(error.value)
    assert "merge_requests" not in str(error.value)


# ---------------------------------------------------------------------- results


def test_results_come_from_the_deployment_that_succeeded(backend, repo):
    resource = creating()
    pending = backend.create_resource_with_id(resource, "").pending_order_id
    pipeline = repo.deploy("success", repo.merge(1), jobs=[("publish", "success", "report")])
    job_id = pipeline["jobs"][0]["id"]
    repo.artifacts[(job_id, "outputs/acme-data-team.json")] = b'{"api": "10.0.0.5:6443"}'
    order = make_order(state="executing", backend_id=pending)

    with (
        mock.patch(f"{MODULE}.marketplace_provider_resources_set_backend_metadata") as metadata,
        mock.patch(f"{MODULE}.marketplace_provider_resources_set_endpoints") as endpoints,
    ):
        backend.on_async_order_done(order, created(), mock.Mock())

    stored = metadata.sync.call_args.kwargs["body"].backend_metadata.to_dict()
    assert stored["outputs"] == {"api": "10.0.0.5:6443"}
    assert "last_pipeline" not in stored
    assert "gitlab.example" not in json.dumps(stored)
    sent = endpoints.sync.call_args.kwargs["body"].endpoints
    assert [(e.name, e.url) for e in sent] == [("Kubernetes API", "https://10.0.0.5:6443")]


def test_the_backend_is_registered():
    from importlib.metadata import entry_points

    names = {e.name: e.value for e in entry_points(group="waldur_site_agent.backends")}
    assert names["gitlab-merge-request"].endswith("merge_request:GitLabMergeRequestBackend")
