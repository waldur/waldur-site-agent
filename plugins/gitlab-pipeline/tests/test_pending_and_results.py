"""Order evaluation, pipeline tracking and results written back to Waldur."""

from __future__ import annotations

import json
from unittest import mock
from uuid import UUID

import pytest
from waldur_site_agent.backend.backends import PendingOrderDecision
from waldur_site_agent.backend.exceptions import BackendError, OrderRejectedError

from .conftest import RESOURCE_UUID, make_order, make_resource

MODULE = "waldur_site_agent_gitlab_pipeline.backend"


# ---------------------------------------------------------------- evaluation


@pytest.fixture()
def waldur_api():
    with (
        mock.patch(f"{MODULE}.marketplace_provider_resources_retrieve") as retrieve,
        mock.patch(f"{MODULE}.marketplace_provider_resources_list") as listing,
    ):
        listing.sync_all.return_value = []
        yield retrieve, listing


def test_a_valid_create_order_is_accepted(backend, waldur_api):
    retrieve, listing = waldur_api
    retrieve.sync.return_value = make_resource()

    decision = backend.evaluate_pending_order(make_order(), mock.Mock())

    assert decision == PendingOrderDecision.ACCEPT
    assert listing.sync_all.call_args.kwargs["backend_id"] == "acme/data-team"


def test_a_create_order_with_a_reserved_name_is_rejected_with_the_reason(backend, waldur_api):
    retrieve, _ = waldur_api
    retrieve.sync.return_value = make_resource(slug="shared")

    with pytest.raises(OrderRejectedError, match="team_name 'shared' is reserved"):
        backend.evaluate_pending_order(make_order(), mock.Mock())


def test_a_backend_id_another_live_resource_has_is_rejected(backend, waldur_api):
    retrieve, listing = waldur_api
    retrieve.sync.return_value = make_resource()
    listing.sync_all.return_value = [
        make_resource(uuid="44444444-4444-4444-4444-444444444444", name="Data-Team", state="OK")
    ]

    with pytest.raises(OrderRejectedError, match="already used by another resource"):
        backend.evaluate_pending_order(make_order(), mock.Mock())


def test_a_terminated_resource_does_not_hold_its_backend_id(backend, waldur_api):
    retrieve, listing = waldur_api
    retrieve.sync.return_value = make_resource()
    listing.sync_all.return_value = [
        make_resource(uuid="44444444-4444-4444-4444-444444444444", state="Terminated")
    ]

    assert backend.evaluate_pending_order(make_order(), mock.Mock()) == PendingOrderDecision.ACCEPT


def test_create_checks_the_backend_id_again_when_it_executes(backend, gitlab, waldur_api):
    """Two orders for one ID can both pass while pending, before either resource has it."""
    _, listing = waldur_api
    listing.sync_all.return_value = [
        make_resource(uuid="44444444-4444-4444-4444-444444444444", name="Data-Team", state="OK")
    ]
    backend.waldur_rest_client = mock.Mock()

    with pytest.raises(BackendError, match="already used by another resource"):
        backend.create_resource_with_id(make_resource(), "ignored")

    assert gitlab.created == []


def test_create_skips_the_execution_check_for_a_resource_that_has_its_backend_id(
    backend, gitlab, waldur_api
):
    _, listing = waldur_api
    backend.waldur_rest_client = mock.Mock()

    backend.create_resource_with_id(
        make_resource(
            backend_id="acme/data-team",
            backend_metadata={"frozen_params": {"client_id": "acme", "team_name": "data-team"}},
        ),
        "ignored",
    )

    listing.sync_all.assert_not_called()
    assert len(gitlab.created) == 1


def test_an_update_lowering_workers_is_rejected(backend, waldur_api):
    retrieve, _ = waldur_api
    retrieve.sync.return_value = make_resource(
        backend_id="acme/data-team", state="OK", options={"worker_count": 3}
    )
    order = make_order(type="Update", attributes={"new_options": {"worker_count": 1}})

    with pytest.raises(OrderRejectedError, match="cannot be decreased"):
        backend.evaluate_pending_order(order, mock.Mock())


def test_an_update_is_rejected_when_the_offering_has_no_update_pipeline(backend, waldur_api):
    backend.settings.operations.pop("update")
    retrieve, _ = waldur_api
    retrieve.sync.return_value = make_resource(backend_id="acme/data-team", state="OK")

    with pytest.raises(OrderRejectedError, match="does not apply changes"):
        backend.evaluate_pending_order(make_order(type="Update"), mock.Mock())


def test_a_terminate_order_is_accepted_without_checks(backend, waldur_api):
    retrieve, _ = waldur_api

    decision = backend.evaluate_pending_order(make_order(type="Terminate"), mock.Mock())

    assert decision == PendingOrderDecision.ACCEPT
    retrieve.sync.assert_not_called()


# ---------------------------------------------------------------- tracking


def test_a_successful_pipeline_completes_the_order(backend, gitlab):
    pipeline = gitlab.add_pipeline("success")
    assert backend.check_pending_order(f"create:{pipeline['id']}") is True


@pytest.mark.parametrize("status", ["created", "pending", "running", "waiting_for_resource"])
def test_an_unfinished_pipeline_keeps_the_order_executing(backend, gitlab, status):
    pipeline = gitlab.add_pipeline(status)
    assert backend.check_pending_order(f"create:{pipeline['id']}") is False


def test_a_failed_pipeline_errs_the_order_naming_failed_jobs(backend, gitlab):
    pipeline = gitlab.add_pipeline(
        "failed",
        jobs=[("cluster-setup", "success", "setup"), ("lint", "failed", "setup")],
    )
    pipeline["bridges"] = [
        {
            "name": "cluster-deploy",
            "stage": "trigger",
            "status": "failed",
            "downstream_pipeline": {"web_url": "https://gitlab.example/cd/-/pipelines/7"},
        }
    ]

    with pytest.raises(BackendError) as error:
        backend.check_pending_order(f"create:{pipeline['id']}")

    message = str(error.value)
    assert pipeline["web_url"] in message
    assert "setup/lint" in message
    assert "trigger/cluster-deploy (https://gitlab.example/cd/-/pipelines/7)" in message


@pytest.mark.parametrize("status", ["canceled", "skipped"])
def test_a_cancelled_or_skipped_pipeline_errs_the_order(backend, gitlab, status):
    pipeline = gitlab.add_pipeline(status)
    with pytest.raises(BackendError, match=status):
        backend.check_pending_order(f"create:{pipeline['id']}")


def test_a_waiting_configured_manual_job_is_played(backend, gitlab):
    pipeline = gitlab.add_pipeline("manual", jobs=[("cluster-setup", "manual", "setup")])

    assert backend.check_pending_order(f"create:{pipeline['id']}") is False
    assert gitlab.played == [pipeline["jobs"][0]["id"]]


def test_a_pipeline_waiting_for_an_unknown_manual_job_is_cancelled_and_erred(backend, gitlab):
    pipeline = gitlab.add_pipeline(
        "manual", jobs=[("approve-by-hand", "manual", "gate"), ("apply", "created", "deploy")]
    )

    with pytest.raises(BackendError, match="approve-by-hand.*cancelled it"):
        backend.check_pending_order(f"create:{pipeline['id']}")
    assert gitlab.cancelled == [pipeline["id"]]
    assert gitlab.played == []


def test_terminate_plays_only_its_own_jobs(backend, gitlab):
    """The destroy pipeline has no play_jobs: a waiting setup job is not played."""
    pipeline = gitlab.add_pipeline(
        "manual", jobs=[("cluster-setup", "manual", "setup"), ("destroy", "created", "destroy")]
    )

    with pytest.raises(BackendError, match="does not play"):
        backend.check_pending_order(f"terminate:{pipeline['id']}")
    assert gitlab.played == []


def test_a_pipeline_left_with_only_an_unplayed_manual_job_has_succeeded(backend, gitlab):
    """GitLab reports "manual" for a finished apply followed by a manual destroy."""
    pipeline = gitlab.add_pipeline(
        "manual", jobs=[("apply", "success", "deploy"), ("destroy", "manual", "cleanup")]
    )

    assert backend.check_pending_order(f"create:{pipeline['id']}") is True
    assert gitlab.cancelled == []


def test_a_manual_pipeline_with_jobs_still_running_is_waited_for(backend, gitlab):
    """Right after a play GitLab can still report "manual" while the played job is pending."""
    pipeline = gitlab.add_pipeline(
        "manual", jobs=[("approve-by-hand", "manual", "gate"), ("lint", "pending", "test")]
    )

    assert backend.check_pending_order(f"create:{pipeline['id']}") is False
    assert gitlab.cancelled == []


def test_a_timed_out_pipeline_errs_the_order_and_is_left_running(backend, gitlab):
    pipeline = gitlab.add_pipeline("running", age_minutes=241)

    with pytest.raises(BackendError, match="not finished after 240 minutes; it was left running"):
        backend.check_pending_order(f"create:{pipeline['id']}")
    assert gitlab.cancelled == []


def test_a_timed_out_pipeline_is_cancelled_when_configured(make_backend, gitlab):
    backend = make_backend(cancel_on_timeout=True)
    pipeline = gitlab.add_pipeline("running", age_minutes=241)

    with pytest.raises(BackendError, match="cancelled it"):
        backend.check_pending_order(f"create:{pipeline['id']}")
    assert gitlab.cancelled == [pipeline["id"]]


def test_an_order_backend_id_that_is_not_a_pipeline_errs(backend):
    with pytest.raises(BackendError, match="not a GitLab pipeline reference"):
        backend.check_pending_order("something-else")


# ---------------------------------------------------------------- results


@pytest.fixture()
def results_api():
    with (
        mock.patch(f"{MODULE}.marketplace_provider_resources_set_backend_metadata") as metadata,
        mock.patch(f"{MODULE}.marketplace_provider_resources_set_endpoints") as endpoints,
    ):
        yield metadata, endpoints


def _done_resource():
    return make_resource(
        backend_id="acme/data-team",
        state="Creating",
        backend_metadata={
            "frozen_params": {"client_id": "acme", "team_name": "data-team"},
            "gitlab_project": "group/provisioning",
        },
    )


def test_the_finished_pipeline_is_recorded_on_the_resource(backend, gitlab, results_api):
    metadata_api, endpoints_api = results_api
    pipeline = gitlab.add_pipeline("success")
    order = make_order(backend_id=f"create:{pipeline['id']}")

    backend.on_async_order_done(order, _done_resource(), mock.Mock())

    body = metadata_api.sync.call_args.kwargs["body"].backend_metadata.to_dict()
    assert body["frozen_params"] == {"client_id": "acme", "team_name": "data-team"}
    assert body["last_pipeline"]["id"] == pipeline["id"]
    assert body["last_pipeline"]["status"] == "success"
    assert "outputs" not in body
    assert metadata_api.sync.call_args.kwargs["uuid"] == UUID(RESOURCE_UUID).hex
    endpoints_api.sync.assert_not_called()


def test_published_outputs_become_metadata_and_endpoints(make_backend, gitlab, results_api):
    metadata_api, endpoints_api = results_api
    backend = make_backend(
        outputs={
            "job": "report",
            "artifact_path": "out/waldur.json",
            "endpoints": [
                {"name": "Kubernetes API", "url": "https://{{ outputs.api_vip }}:6443"},
                {"name": "Missing", "url": "{{ outputs.no_such_key }}"},
            ],
        }
    )
    pipeline = gitlab.add_pipeline("success", jobs=[("report", "success", "report")])
    job_id = pipeline["jobs"][0]["id"]
    gitlab.artifacts[(job_id, "out/waldur.json")] = json.dumps({"api_vip": "10.1.2.3"}).encode()

    backend.on_async_order_done(
        make_order(backend_id=f"create:{pipeline['id']}"), _done_resource(), mock.Mock()
    )

    body = metadata_api.sync.call_args.kwargs["body"].backend_metadata.to_dict()
    assert body["outputs"] == {"api_vip": "10.1.2.3"}
    endpoints = endpoints_api.sync.call_args.kwargs["body"].endpoints
    assert [(e.name, e.url) for e in endpoints] == [("Kubernetes API", "https://10.1.2.3:6443")]


def test_dotenv_outputs_are_parsed(make_backend, gitlab, results_api):
    metadata_api, _ = results_api
    backend = make_backend(
        outputs={"job": "report", "artifact_path": "out.env", "format": "dotenv"}
    )
    pipeline = gitlab.add_pipeline("success", jobs=[("report", "success", "report")])
    gitlab.artifacts[(pipeline["jobs"][0]["id"], "out.env")] = b"# comment\nAPI_VIP='10.1.2.3'\nX=1\n"

    backend.on_async_order_done(
        make_order(backend_id=f"update:{pipeline['id']}"), _done_resource(), mock.Mock()
    )

    body = metadata_api.sync.call_args.kwargs["body"].backend_metadata.to_dict()
    assert body["outputs"] == {"API_VIP": "10.1.2.3", "X": "1"}
    assert body["last_pipeline"]["operation"] == "update"


def test_missing_outputs_still_record_the_pipeline(make_backend, gitlab, results_api):
    metadata_api, _ = results_api
    backend = make_backend(outputs={"job": "report", "artifact_path": "out.json"})
    pipeline = gitlab.add_pipeline("success")  # no "report" job

    backend.on_async_order_done(
        make_order(backend_id=f"create:{pipeline['id']}"), _done_resource(), mock.Mock()
    )

    body = metadata_api.sync.call_args.kwargs["body"].backend_metadata.to_dict()
    assert "outputs" not in body
    assert body["last_pipeline"]["id"] == pipeline["id"]


def test_a_failure_to_record_results_does_not_fail_the_order(backend, gitlab, results_api):
    metadata_api, _ = results_api
    metadata_api.sync.side_effect = RuntimeError("Waldur said no")
    pipeline = gitlab.add_pipeline("success")

    backend.on_async_order_done(
        make_order(backend_id=f"create:{pipeline['id']}"), _done_resource(), mock.Mock()
    )


# ---------------------------------------------------------------- the rest


def test_metadata_is_not_rebuilt_by_the_status_sync(backend):
    assert backend.get_resource_metadata("acme/data-team") is None


def test_unsupported_status_changes_are_reported_as_not_done(backend):
    assert backend.pause_resource("acme/data-team") is False
    assert backend.downscale_resource("acme/data-team") is False
    assert backend.restore_resource("acme/data-team") is False


def test_missing_infrastructure_is_never_recreated(backend, gitlab):
    assert backend.recreate_missing_resource(_done_resource()) is False
    assert backend.pull_resource(_done_resource()) is None
    assert gitlab.created == []


def test_users_are_not_managed(backend):
    added = backend.add_users_to_resource(_done_resource(), {"alice", "bob"})
    assert added == set()
    assert added.failed == {}
    assert backend.remove_users_from_resource(_done_resource(), {"bob", "alice"}) == [
        "alice",
        "bob",
    ]


def test_ping_and_preflight(backend, gitlab):
    assert backend.ping() is True
    gitlab.down = True
    assert backend.ping() is False
    with pytest.raises(BackendError):
        backend.ping(raise_exception=True)


def test_endpoints_see_every_param_not_only_the_frozen_ones(make_backend, gitlab, results_api):
    _, endpoints_api = results_api
    backend = make_backend(
        outputs={
            "job": "report",
            "artifact_path": "out.json",
            "endpoints": [
                {
                    "name": "Dashboard ({{ params.worker_flavor }})",
                    "url": "https://{{ outputs.host }}/{{ params.team_name }}",
                }
            ],
        }
    )
    pipeline = gitlab.add_pipeline("success", jobs=[("report", "success", "report")])
    gitlab.artifacts[(pipeline["jobs"][0]["id"], "out.json")] = b'{"host": "dash.example"}'

    backend.on_async_order_done(
        make_order(backend_id=f"create:{pipeline['id']}"), _done_resource(), mock.Mock()
    )

    endpoints = endpoints_api.sync.call_args.kwargs["body"].endpoints
    assert [(e.name, e.url) for e in endpoints] == [
        ("Dashboard (4vcpu-12gb)", "https://dash.example/data-team")
    ]
