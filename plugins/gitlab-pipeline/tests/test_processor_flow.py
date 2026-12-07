"""The real order processor driving this backend through create and terminate.

Waldur is mocked at the API-function level; GitLab is the fake from conftest.
"""

from __future__ import annotations

from unittest import mock

import pytest
from waldur_api_client.models.order_state import OrderState
from waldur_site_agent.common.processors import OfferingOrderProcessor

from .conftest import make_order, make_resource

PROCESSORS = "waldur_site_agent.common.processors"
BACKEND = "waldur_site_agent_gitlab_pipeline.backend"


@pytest.fixture()
def waldur():
    """Waldur as seen by the processor: one resource, one order, state kept in memory."""
    state = {
        "resource": make_resource(offering_plugin_options={}),
        "order": make_order(state="executing"),
    }
    patches = {
        name: mock.patch(f"{PROCESSORS}.{name}")
        for name in (
            "marketplace_provider_resources_retrieve",
            "marketplace_provider_resources_set_backend_id",
            "marketplace_provider_resources_set_backend_metadata",
            "marketplace_orders_retrieve",
            "marketplace_orders_set_backend_id",
            "marketplace_orders_set_state_done",
            "marketplace_orders_set_state_erred",
        )
    }
    patches["backend_metadata"] = mock.patch(
        f"{BACKEND}.marketplace_provider_resources_set_backend_metadata"
    )
    mocks = {name: patcher.start() for name, patcher in patches.items()}

    mocks["marketplace_provider_resources_retrieve"].sync.side_effect = lambda **_: state[
        "resource"
    ]
    mocks["marketplace_orders_retrieve"].sync.side_effect = lambda **_: mock.Mock(
        state=OrderState.EXECUTING
    )

    def set_resource_backend_id(**kwargs):
        state["resource"] = make_resource(
            offering_plugin_options={},
            backend_id=kwargs["body"].backend_id,
            backend_metadata=state["resource"].backend_metadata.to_dict(),
        )

    def set_resource_metadata(**kwargs):
        state["resource"] = make_resource(
            offering_plugin_options={},
            backend_id=state["resource"].backend_id,
            backend_metadata=kwargs["body"].backend_metadata.to_dict(),
        )

    def set_order_backend_id(**kwargs):
        state["order"] = make_order(state="executing", backend_id=kwargs["body"].backend_id)

    mocks["marketplace_provider_resources_set_backend_id"].sync.side_effect = (
        set_resource_backend_id
    )
    mocks["marketplace_provider_resources_set_backend_metadata"].sync.side_effect = (
        set_resource_metadata
    )
    mocks["backend_metadata"].sync.side_effect = set_resource_metadata
    mocks["marketplace_orders_set_backend_id"].sync.side_effect = set_order_backend_id
    yield state, mocks
    for patcher in patches.values():
        patcher.stop()


@pytest.fixture()
def processor(backend):
    processor = OfferingOrderProcessor.__new__(OfferingOrderProcessor)
    processor.waldur_rest_client = mock.Mock()
    processor.offering = mock.Mock(backend_settings={}, uuid="offering-uuid")
    processor.offering.name = "Team Kubernetes Cluster"
    processor.resource_backend = backend
    processor.expose_backend_error_details = True
    processor._fetch_user_context_for_resource = mock.Mock(return_value={})
    processor._resolve_plan_limits = mock.Mock(return_value={})
    processor._fetch_service_provider_ssh_keys = mock.Mock(return_value={})
    processor._sync_resource_service_accounts = mock.Mock()
    processor._sync_resource_course_accounts = mock.Mock()
    return processor


def test_create_runs_the_pipeline_and_completes_when_it_succeeds(processor, waldur, gitlab):
    state, mocks = waldur
    gitlab.new_pipeline_jobs = [("cluster-setup", "manual", "setup")]

    # Cycle 1: the pipeline starts, the order waits for it.
    processor.process_order(state["order"])

    pipeline_id = max(gitlab.pipelines)
    assert state["resource"].backend_id == "acme/data-team"
    assert state["resource"].backend_metadata.to_dict()["frozen_params"]["team_name"] == (
        "data-team"
    )
    assert state["order"].backend_id == f"create:{pipeline_id}"
    assert len(gitlab.played) == 1
    mocks["marketplace_orders_set_state_done"].sync_detailed.assert_not_called()

    # Cycle 2: still running.
    processor.process_order(state["order"])
    assert len(gitlab.created) == 1
    mocks["marketplace_orders_set_state_done"].sync_detailed.assert_not_called()

    # Cycle 3: the pipeline succeeded.
    gitlab.pipelines[pipeline_id]["status"] = "success"
    processor.process_order(state["order"])

    mocks["marketplace_orders_set_state_done"].sync_detailed.assert_called_once()
    mocks["marketplace_orders_set_state_erred"].sync_detailed.assert_not_called()
    metadata = state["resource"].backend_metadata.to_dict()
    assert metadata["last_pipeline"]["status"] == "success"
    assert metadata["frozen_params"] == {"client_id": "acme", "team_name": "data-team"}
    assert len(gitlab.created) == 1


def test_a_failed_pipeline_errs_the_order_with_its_jobs(processor, waldur, gitlab):
    state, mocks = waldur
    processor.process_order(state["order"])
    pipeline_id = max(gitlab.pipelines)
    gitlab.pipelines[pipeline_id]["status"] = "failed"
    gitlab.pipelines[pipeline_id]["jobs"] = [
        {"id": 1, "name": "cluster-setup", "stage": "setup", "status": "failed"}
    ]

    processor.process_order(state["order"])

    mocks["marketplace_orders_set_state_done"].sync_detailed.assert_not_called()
    erred = mocks["marketplace_orders_set_state_erred"].sync_detailed.call_args.kwargs["body"]
    assert "setup/cluster-setup" in erred.error_message


def test_a_retried_order_runs_a_new_pipeline(processor, waldur, gitlab):
    """Waldur's Retry keeps the order's backend_id: the failed pipeline is not polled again."""
    state, mocks = waldur
    processor.process_order(state["order"])
    failed_id = max(gitlab.pipelines)
    gitlab.pipelines[failed_id]["status"] = "failed"

    processor.process_order(state["order"])

    mocks["marketplace_orders_set_state_erred"].sync_detailed.assert_called_once()
    assert state["order"].backend_id == f"failed:create:{failed_id}"

    processor.process_order(state["order"])

    retried_id = max(gitlab.pipelines)
    assert retried_id != failed_id
    assert state["order"].backend_id == f"create:{retried_id}"
    mocks["marketplace_orders_set_state_erred"].sync_detailed.assert_called_once()


def test_terminate_runs_the_destroy_pipeline_and_waits_for_it(processor, waldur, gitlab):
    state, mocks = waldur
    state["resource"] = make_resource(
        offering_plugin_options={},
        backend_id="acme/data-team",
        state="OK",
        backend_metadata={"frozen_params": {"client_id": "acme", "team_name": "data-team"}},
    )
    state["order"] = make_order(state="executing", type="Terminate")

    processor.process_order(state["order"])

    pipeline_id = max(gitlab.pipelines)
    assert gitlab.pipelines[pipeline_id]["variables"]["ACTION"] == "destroy"
    assert state["order"].backend_id == f"terminate:{pipeline_id}"
    mocks["marketplace_orders_set_state_done"].sync_detailed.assert_not_called()

    state["order"] = make_order(
        state="executing", type="Terminate", backend_id=state["order"].backend_id
    )
    gitlab.pipelines[pipeline_id]["status"] = "success"
    processor.process_order(state["order"])

    mocks["marketplace_orders_set_state_done"].sync_detailed.assert_called_once()
