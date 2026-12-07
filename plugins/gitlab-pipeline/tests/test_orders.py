"""Create, update and terminate: what pipeline the backend starts, and with what."""

from __future__ import annotations

import json

from unittest import mock

import pytest
from waldur_site_agent.backend.exceptions import BackendError, BackendNotReadyError

from waldur_site_agent_gitlab_pipeline.backend import InvalidOrderError
from waldur_site_agent_gitlab_pipeline.schemas import ParamSpec

from .conftest import ORDER_UUID, RESOURCE_UUID, make_order, make_resource

MODULE = "waldur_site_agent_gitlab_pipeline.backend"
SETUP_JOB = ("cluster-setup", "manual", "setup")
DEPLOY_JOB = ("cluster-deploy", "created", "trigger")


def test_create_starts_the_pipeline_with_rendered_variables(backend, gitlab):
    gitlab.new_pipeline_jobs = [SETUP_JOB, DEPLOY_JOB]

    info = backend.create_resource_with_id(make_resource(), "ignored-generated-id")

    assert len(gitlab.created) == 1
    request = gitlab.created[0]
    assert request["ref"] == "main"
    variables = {item["key"]: item["value"] for item in request["variables"]}
    assert variables["ACTION"] == "apply"
    assert variables["WALDUR_SOURCE"] == "api"
    assert variables["WALDUR_TRIGGER_TYPE"] == "cluster"
    assert json.loads(variables["WALDUR_PAYLOAD"]) == {
        "client_id": "acme",
        "team_name": "data-team",
        "worker_count": 2,
        "worker_flavor": "4vcpu-12gb",
    }
    assert variables["WALDUR_OPERATION"] == "create"
    assert variables["WALDUR_RESOURCE_UUID"] == RESOURCE_UUID
    assert variables["WALDUR_RESOURCE_ID"] == "acme/data-team"
    assert variables["WALDUR_REQUEST"] == f"{RESOURCE_UUID}:create"
    assert variables["WALDUR_CONCURRENCY_KEY"] == "acme"
    contract = json.loads(variables["WALDUR_CONTEXT"])
    assert contract["version"] == 1
    assert contract["params"]["team_name"] == "data-team"
    assert contract["resource"]["customer_slug"] == "acme"

    pipeline_id = gitlab.created and max(gitlab.pipelines)
    assert info.backend_id == "acme/data-team"
    assert info.pending_order_id == f"create:{pipeline_id}"
    assert info.backend_metadata["frozen_params"] == {"client_id": "acme", "team_name": "data-team"}
    assert info.backend_metadata["last_pipeline"]["id"] == pipeline_id
    setup = gitlab.pipelines[pipeline_id]["jobs"][0]
    assert gitlab.played == [setup["id"]]


def test_create_waits_briefly_for_the_manual_job_to_appear(backend, gitlab):
    gitlab.new_pipeline_jobs = [("cluster-setup", "created", "setup")]
    sleeps = []

    def turn_manual(seconds):
        sleeps.append(seconds)
        for pipeline in gitlab.pipelines.values():
            pipeline["jobs"][0]["status"] = "manual"

    backend._sleep = turn_manual
    backend.create_resource_with_id(make_resource(), "")

    assert len(sleeps) == 1
    assert len(gitlab.played) == 1


def test_create_without_the_manual_job_leaves_playing_to_the_status_check(backend, gitlab):
    gitlab.new_pipeline_jobs = [DEPLOY_JOB]

    info = backend.create_resource_with_id(make_resource(), "")

    assert info.pending_order_id.startswith("create:")
    assert gitlab.played == []


def test_the_backend_id_comes_from_waldur_slugs_not_the_name(backend, gitlab):
    info = backend.create_resource_with_id(
        make_resource(name="Équipe Données Ünivers", slug="equipe-don-2"), ""
    )

    assert info.backend_id == "acme/equipe-don-2"


def test_retried_create_keeps_the_backend_id_and_stored_params(backend, gitlab):
    """A create retried after the resource got its ID reuses ID and frozen params."""
    resource = make_resource(
        name="Renamed Meanwhile",
        backend_id="acme/data-team",
        backend_metadata={"frozen_params": {"client_id": "acme", "team_name": "data-team"}},
    )

    info = backend.create_resource_with_id(resource, "")

    variables = {item["key"]: item["value"] for item in gitlab.created[0]["variables"]}
    assert info.backend_id == "acme/data-team"
    assert json.loads(variables["WALDUR_PAYLOAD"])["team_name"] == "data-team"


@pytest.mark.parametrize("slug", ["shared", "global", "system"])
def test_reserved_team_names_are_refused(backend, gitlab, slug):
    with pytest.raises(InvalidOrderError, match="is reserved"):
        backend.create_resource_with_id(make_resource(slug=slug), "")
    assert gitlab.created == []


def test_a_missing_required_value_is_refused(backend, gitlab):
    with pytest.raises(InvalidOrderError, match="worker_flavor is required"):
        backend.create_resource_with_id(make_resource(attributes={}), "")
    assert gitlab.created == []


def test_a_value_of_the_wrong_type_is_refused(backend):
    resource = make_resource(attributes={"worker_flavor": "x", "worker_count": "three"})
    with pytest.raises(InvalidOrderError, match="worker_count must be of type int"):
        backend.create_resource_with_id(resource, "")


def test_a_resource_without_a_slug_is_refused(backend):
    with pytest.raises(InvalidOrderError, match="team_name is required"):
        backend.create_resource_with_id(make_resource(slug=""), "")


def test_a_slug_waldur_derived_from_nothing_is_refused(backend, gitlab):
    """Waldur slugs a name like '!!!' to '-<n>': the pattern keeps it off the backend."""
    with pytest.raises(InvalidOrderError, match="team_name"):
        backend.create_resource_with_id(make_resource(slug="-8375"), "")
    assert gitlab.created == []


def test_terminate_uses_the_values_stored_at_creation(backend, gitlab):
    """Renaming the resource or its customer must not retarget the destroy pipeline."""
    resource = make_resource(
        name="Someone Else's Team",
        customer_slug="other",
        backend_id="acme/data-team",
        state="OK",
        backend_metadata={"frozen_params": {"client_id": "acme", "team_name": "data-team"}},
    )

    pending_id = backend.delete_resource(resource)

    variables = {item["key"]: item["value"] for item in gitlab.created[0]["variables"]}
    assert variables["ACTION"] == "destroy"
    assert variables["CONFIRM_DESTROY"] == "true"
    assert json.loads(variables["WALDUR_PAYLOAD"]) == {"client_id": "acme", "team_name": "data-team"}
    assert variables["WALDUR_RESOURCE_ID"] == "acme/data-team"
    assert pending_id == f"terminate:{max(gitlab.pipelines)}"


def test_terminate_of_a_resource_never_created_does_nothing(backend, gitlab):
    assert backend.delete_resource(make_resource(backend_id="")) is None
    assert gitlab.created == []


def test_terminate_without_a_terminate_pipeline_leaves_the_infrastructure(make_backend, gitlab):
    settings_backend = make_backend()
    settings_backend.settings.operations.pop("terminate")

    assert settings_backend.delete_resource(make_resource(backend_id="acme/data-team")) is None
    assert gitlab.created == []


def test_update_sends_the_resource_as_the_order_leaves_it(backend, gitlab):
    resource = make_resource(
        backend_id="acme/data-team",
        state="OK",
        options={"worker_count": 2},
        backend_metadata={"frozen_params": {"client_id": "acme", "team_name": "data-team"}},
    )
    order = make_order(type="Update", attributes={"new_options": {"worker_count": 4}})

    pending_id = backend.update_resource(resource, order)

    variables = {item["key"]: item["value"] for item in gitlab.created[0]["variables"]}
    assert json.loads(variables["WALDUR_PAYLOAD"])["worker_count"] == 4
    contract = json.loads(variables["WALDUR_CONTEXT"])
    assert contract["previous"]["options"] == {"worker_count": 2}
    assert contract["resource"]["options"] == {"worker_count": 4}
    assert contract["order_uuid"] == "33333333-3333-3333-3333-333333333333"
    assert pending_id.startswith("update:")


def test_update_may_not_lower_a_value_that_must_not_decrease(backend, gitlab):
    resource = make_resource(backend_id="acme/data-team", options={"worker_count": 3})
    order = make_order(type="Update", attributes={"new_options": {"worker_count": 2}})

    with pytest.raises(InvalidOrderError, match="worker_count cannot be decreased"):
        backend.update_resource(resource, order)
    assert gitlab.created == []


def test_a_param_read_only_from_the_order_has_no_earlier_value_to_compare(backend, gitlab):
    """Documented: decreases are measured from the resource as it was before the order.

    The order is not part of that earlier state; with it, the old and the new
    value would be the same and the check would pass for the wrong reason.
    """
    backend.settings.params["nodes"] = ParamSpec(
        value="{{ order.limits.nodes }}", type="int", allow_decrease=False
    )
    resource = make_resource(backend_id="acme/data-team", limits={"nodes": 3})
    order = make_order(type="Update", limits={"nodes": 2})

    context = backend._prepare(resource, "update", order)

    assert context["params"]["nodes"] == 2
    assert backend._previous_params(context, {})["nodes"] is None


def test_a_decrease_of_a_param_read_from_the_resource_is_refused(backend, gitlab):
    backend.settings.params["nodes"] = ParamSpec(
        value="{{ resource.limits.nodes }}", type="int", allow_decrease=False
    )
    resource = make_resource(backend_id="acme/data-team", limits={"nodes": 3})
    order = make_order(type="Update", limits={"nodes": 2})

    with pytest.raises(InvalidOrderError, match="nodes cannot be decreased"):
        backend.update_resource(resource, order)
    assert gitlab.created == []


def test_an_earlier_value_that_fails_a_newer_rule_does_not_block_an_update(backend, gitlab):
    backend.settings.params["worker_count"].pattern = "[4-9]"
    resource = make_resource(backend_id="acme/data-team", options={"worker_count": 3})
    order = make_order(type="Update", attributes={"new_options": {"worker_count": 4}})

    backend.update_resource(resource, order)

    assert len(gitlab.created) == 1


def test_update_may_lower_a_value_when_allowed(make_backend, gitlab):
    backend = make_backend()
    backend.settings.params["worker_count"].allow_decrease = True
    resource = make_resource(backend_id="acme/data-team", options={"worker_count": 3})
    order = make_order(type="Update", attributes={"new_options": {"worker_count": 2}})

    backend.update_resource(resource, order)

    assert len(gitlab.created) == 1


def test_a_second_pipeline_for_the_same_key_waits(backend, gitlab):
    running = gitlab.add_pipeline("running", {"WALDUR_CONCURRENCY_KEY": "acme"})

    with pytest.raises(BackendNotReadyError, match=str(running["id"])):
        backend.create_resource_with_id(make_resource(), "")
    assert gitlab.created == []


def test_pipelines_for_other_keys_do_not_block(backend, gitlab):
    gitlab.add_pipeline("running", {"WALDUR_CONCURRENCY_KEY": "another-client"})
    gitlab.add_pipeline("success", {"WALDUR_CONCURRENCY_KEY": "acme"})

    backend.create_resource_with_id(make_resource(), "")

    assert len(gitlab.created) == 1


def test_a_retried_order_adopts_the_pipeline_already_running_for_it(backend, gitlab):
    """The agent stopped after starting the pipeline but before recording it."""
    running = gitlab.add_pipeline(
        "running",
        {"WALDUR_REQUEST": f"{RESOURCE_UUID}:create", "WALDUR_CONCURRENCY_KEY": "acme"},
    )

    info = backend.create_resource_with_id(make_resource(), "")

    assert gitlab.created == []
    assert info.pending_order_id == f"create:{running['id']}"


def test_unreadable_variables_wait_while_any_pipeline_runs(backend, gitlab):
    gitlab.variables_forbidden = True
    gitlab.add_pipeline("running")

    with pytest.raises(BackendNotReadyError, match="unreadable"):
        backend.create_resource_with_id(make_resource(), "")


def test_unreadable_variables_do_not_block_an_idle_project(backend, gitlab):
    gitlab.variables_forbidden = True
    gitlab.add_pipeline("manual")  # e.g. left behind by a person; nothing runs

    backend.create_resource_with_id(make_resource(), "")

    assert len(gitlab.created) == 1


def test_gitlab_down_is_retried_not_erred(backend, gitlab):
    gitlab.down = True

    with pytest.raises(BackendNotReadyError, match="unreachable"):
        backend.create_resource_with_id(make_resource(), "")


def test_a_new_order_does_not_adopt_the_pipeline_of_an_earlier_one(backend, gitlab):
    """An update still running for an earlier order carries that order's values."""
    earlier = gitlab.add_pipeline(
        "running",
        {"WALDUR_REQUEST": f"{RESOURCE_UUID}:update:44444444-4444-4444-4444-444444444444"},
    )
    resource = make_resource(
        backend_id="acme/data-team",
        state="OK",
        backend_metadata={"frozen_params": {"client_id": "another", "team_name": "data-team"}},
    )

    pending_id = backend.update_resource(resource, make_order(type="Update"))

    assert len(gitlab.created) == 1
    assert pending_id != f"update:{earlier['id']}"
    variables = {item["key"]: item["value"] for item in gitlab.created[0]["variables"]}
    assert variables["WALDUR_REQUEST"] == f"{RESOURCE_UUID}:update:{ORDER_UUID}"


def test_create_names_its_order_and_gives_templates_the_order(make_backend, gitlab):
    """The order is read from the resource: the same values as when it was checked."""
    backend = make_backend(
        params={
            "client_id": {"value": "{{ resource.customer_slug }}", "frozen": True},
            "tier": {"value": "{{ order.attributes.tier }}", "required": True},
        },
        resource_id="{{ params.client_id }}",
        operations={"create": {"variables": {"TIER": "{{ params.tier }}"}}},
    )
    resource = make_resource(
        creation_order=make_order(attributes={"tier": "gold"}).to_dict()
    )

    backend.create_resource_with_id(resource, "")

    variables = {item["key"]: item["value"] for item in gitlab.created[0]["variables"]}
    assert variables["TIER"] == "gold"
    assert variables["WALDUR_REQUEST"] == f"{RESOURCE_UUID}:create:{ORDER_UUID}"


def test_terminate_names_its_order(backend, gitlab):
    resource = make_resource(
        backend_id="acme/data-team",
        state="Terminating",
        backend_metadata={"frozen_params": {"client_id": "acme", "team_name": "data-team"}},
        order_in_progress=make_order(type="Terminate", state="executing").to_dict(),
    )

    backend.delete_resource(resource)

    variables = {item["key"]: item["value"] for item in gitlab.created[0]["variables"]}
    assert variables["WALDUR_REQUEST"] == f"{RESOURCE_UUID}:terminate:{ORDER_UUID}"


def test_a_manual_pipeline_that_did_its_work_does_not_hold_the_key(backend, gitlab):
    """Its status stays manual for good: a manual destroy after apply."""
    gitlab.add_pipeline(
        "manual",
        {"WALDUR_CONCURRENCY_KEY": "acme"},
        jobs=[("apply", "success", "deploy"), ("destroy", "manual", "cleanup")],
    )

    backend.create_resource_with_id(make_resource(), "")

    assert len(gitlab.created) == 1


def test_a_manual_pipeline_with_work_left_holds_the_key(backend, gitlab):
    gitlab.add_pipeline(
        "manual",
        {"WALDUR_CONCURRENCY_KEY": "acme"},
        jobs=[("approve", "manual", "gate"), ("apply", "created", "deploy")],
    )

    with pytest.raises(BackendNotReadyError):
        backend.create_resource_with_id(make_resource(), "")


def test_a_manual_pipeline_older_than_the_timeout_is_not_looked_at(backend, gitlab):
    """Its order erred or cancelled it at the timeout; nothing runs unless played by hand."""
    old = gitlab.add_pipeline(
        "manual",
        {"WALDUR_CONCURRENCY_KEY": "acme"},
        jobs=[("approve", "manual", "gate"), ("apply", "created", "deploy")],
        age_minutes=241,
    )

    backend.create_resource_with_id(make_resource(), "")

    assert len(gitlab.created) == 1
    assert old["id"] not in gitlab.variables_read


def test_a_key_held_past_the_timeout_errs_the_order_instead_of_waiting(backend, gitlab):
    """Its own order erred at the timeout: nobody will finish it."""
    stuck = gitlab.add_pipeline("running", {"WALDUR_CONCURRENCY_KEY": "acme"}, age_minutes=241)

    with pytest.raises(BackendError, match=rf"{stuck['id']}.*cancel it in GitLab"):
        backend.create_resource_with_id(make_resource(), "")
    assert gitlab.created == []


def test_a_pipeline_deleted_while_listed_is_skipped(backend, gitlab):
    gone = gitlab.add_pipeline("running", {"WALDUR_CONCURRENCY_KEY": "acme"})
    gitlab.variables_gone.add(gone["id"])

    backend.create_resource_with_id(make_resource(), "")

    assert len(gitlab.created) == 1


def test_a_failure_to_play_after_start_still_records_the_pipeline(backend, gitlab):
    gitlab.new_pipeline_jobs = [SETUP_JOB, DEPLOY_JOB]
    gitlab.play_forbidden = True

    info = backend.create_resource_with_id(make_resource(), "")

    pipeline_id = max(gitlab.pipelines)
    assert info.backend_id == "acme/data-team"
    assert info.pending_order_id == f"create:{pipeline_id}"

    gitlab.pipelines[pipeline_id]["status"] = "manual"
    with pytest.raises(BackendError, match="Unable to play.*cancelled it"):
        backend.check_pending_order(info.pending_order_id)
    assert gitlab.cancelled == [pipeline_id]


@pytest.fixture()
def waldur_client(backend):
    """A Waldur client on the backend, as the processor gives it; no other resources."""
    backend.waldur_rest_client = mock.Mock()
    with mock.patch(f"{MODULE}.marketplace_provider_resources_list") as listing:
        listing.sync_all.return_value = []
        yield


def test_frozen_params_are_stored_before_the_pipeline_starts(backend, gitlab, waldur_client):
    started_before_store = []
    with mock.patch(f"{MODULE}.marketplace_provider_resources_set_backend_metadata") as metadata_api:
        metadata_api.sync.side_effect = lambda **_: started_before_store.append(
            bool(gitlab.created)
        )
        backend.create_resource_with_id(make_resource(), "")

    assert started_before_store == [False]
    body = metadata_api.sync.call_args.kwargs["body"].backend_metadata.to_dict()
    assert body["frozen_params"] == {"client_id": "acme", "team_name": "data-team"}


def test_no_pipeline_starts_when_the_frozen_params_cannot_be_stored(
    backend, gitlab, waldur_client
):
    with mock.patch(f"{MODULE}.marketplace_provider_resources_set_backend_metadata") as metadata_api:
        metadata_api.sync.side_effect = RuntimeError("Waldur unavailable")
        with pytest.raises(RuntimeError):
            backend.create_resource_with_id(make_resource(), "")

    assert gitlab.created == []


def test_a_pipeline_another_user_started_is_ignored_not_a_reason_to_stop_reading(backend, gitlab):
    """A Developer token cannot read the variables of other users' pipelines."""
    gitlab.add_pipeline("manual", {"WALDUR_CONCURRENCY_KEY": "acme"}, user_id=1)
    ours = gitlab.add_pipeline(
        "running", {"WALDUR_CONCURRENCY_KEY": "acme"}, jobs=[("apply", "running", "deploy")]
    )

    with pytest.raises(BackendNotReadyError, match=str(ours["id"])):
        backend.create_resource_with_id(make_resource(), "")
    assert backend._variables_readable


def test_a_token_that_cannot_read_its_own_pipelines_falls_back_to_waiting(backend, gitlab):
    gitlab.variables_forbidden = True
    gitlab.add_pipeline("running", {"WALDUR_CONCURRENCY_KEY": "acme"})

    with pytest.raises(BackendNotReadyError, match="unreadable"):
        backend.create_resource_with_id(make_resource(), "")
    assert not backend._variables_readable
