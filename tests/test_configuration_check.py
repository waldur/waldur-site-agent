"""The periodic check whether an agent runs the configuration Waldur serves.

An offering loaded from Waldur reports its loaded version; when Waldur answers that
it now serves another, the agent warns that a restart is needed and names what
changed, without a value and without reloading. Endpoints are mocked with respx.
"""

from __future__ import annotations

import copy
import importlib
import json
from unittest import mock

import httpx
import pytest
import respx

from tests.test_configuration_from_waldur import ENDPOINT, SERVED, UUID, bootstrap, load
from waldur_site_agent.common import configuration_check
from waldur_site_agent.event_processing import main

IDENTITY_UUID = "1d000000000000000000000000000001"
IDENTITIES = "https://waldur.example.com/api/marketplace-site-agent-identities/"
REPORT = f"{IDENTITIES}{IDENTITY_UUID}/report_configuration/"
NEW_VERSION = "b" * 64
SECRET_LOOKING_VALUE = "s3cr3t-prefix"

CHANGES = [
    {"section": "offering", "key": "name", "change": "changed", "fields": [], "old_backend": None, "new_backend": None},
    {
        "section": "role",
        "key": "reporting_backend",
        "change": "changed",
        "fields": [],
        "old_backend": "slurm",
        "new_backend": "cscs-dwdi-compute",
    },
    {
        "section": "backend_setting",
        "key": "allocation_prefix",
        "change": "changed",
        "fields": [],
        "old_backend": None,
        "new_backend": None,
    },
    {
        "section": "component",
        "key": "cpu",
        "change": "changed",
        "fields": ["unit_factor"],
        "old_backend": None,
        "new_backend": None,
    },
    {"section": "policy", "key": "grace_ratio", "change": "added", "fields": [], "old_backend": None, "new_backend": None},
]


def status(restart_needed, **extra):
    return {
        "agent_mode": "order_process",
        "loaded_version": SERVED["version"],
        "current_version": NEW_VERSION if restart_needed else SERVED["version"],
        "reported_at": "2026-12-12T00:00:00Z",
        "restart_needed": restart_needed,
        "changes_known": True,
        "changes": CHANGES if restart_needed else [],
        **extra,
    }


@pytest.fixture
def router():
    served = copy.deepcopy(SERVED)
    with respx.mock(assert_all_called=False) as router:
        router.get(ENDPOINT).mock(return_value=httpx.Response(200, json=served))
        router.get(IDENTITIES).mock(return_value=httpx.Response(200, json=[{"uuid": IDENTITY_UUID}]))
        yield router


@pytest.fixture
def configuration(router):
    configuration = load(bootstrap())
    configuration.waldur_site_agent_mode = "order_process"
    return configuration


def run_check(configuration, **kwargs):
    check = configuration_check.ConfigurationCheck(configuration, **kwargs)
    with mock.patch.object(configuration_check, "logger") as logger:
        check.run()
    return check, logger


def test_agent_reports_the_version_it_loaded(router, configuration):
    report = router.post(REPORT).mock(return_value=httpx.Response(200, json=status(False)))

    _, logger = run_check(configuration)

    assert report.call_count == 1
    assert json.loads(report.calls[0].request.content) == {
        "agent_mode": "order_process",
        "configuration_version": SERVED["version"],
    }
    identities_request = router.routes[1].calls[0].request
    assert identities_request.url.params["name"] == f"agent-{UUID}"
    logger.warning.assert_not_called()


def test_restart_needed_is_warned_with_the_changed_keys_only(router, configuration):
    router.post(REPORT).mock(return_value=httpx.Response(200, json=status(True)))
    offering = configuration.waldur_offerings[0]

    _, logger = run_check(configuration)

    assert logger.warning.call_count == 1
    args, kwargs = logger.warning.call_args
    message = args[0] % args[1:]
    assert "restart needed" in message
    assert offering.name in message
    assert UUID in message
    assert NEW_VERSION in message
    for expected in (
        "offering name",
        "role reporting_backend (slurm -> cscs-dwdi-compute)",
        "backend setting allocation_prefix",
        "component cpu (unit_factor)",
        "policy grace_ratio added",
    ):
        assert expected in message
    assert kwargs["configuration_restart_needed"] is True
    assert SECRET_LOOKING_VALUE not in message
    # The local secrets never reach the warning either.
    assert "s3cret" not in message
    assert "s3cret" not in json.dumps(kwargs)


def test_the_agent_does_not_reload(router, configuration):
    router.post(REPORT).mock(return_value=httpx.Response(200, json=status(True)))
    offering = configuration.waldur_offerings[0]
    before = offering.model_dump()

    run_check(configuration)

    assert offering.configuration_version == SERVED["version"]
    assert offering.model_dump() == before


def test_version_waldur_no_longer_keeps_is_still_a_restart(router, configuration):
    router.post(REPORT).mock(
        return_value=httpx.Response(200, json=status(True, changes=[], changes_known=False))
    )

    _, logger = run_check(configuration)

    args, _ = logger.warning.call_args
    assert "not known" in args[0] % args[1:]


def test_older_waldur_skips_the_check_with_one_info_message(router, configuration):
    report = router.post(REPORT).mock(return_value=httpx.Response(404, json={"detail": "Not found."}))
    check = configuration_check.ConfigurationCheck(configuration)

    with mock.patch.object(configuration_check, "logger") as logger:
        check.run()
        check.run()

    assert report.call_count == 1
    assert logger.info.call_count == 1
    logger.warning.assert_not_called()


def test_waldur_unreachable_is_one_warning_and_the_next_check_retries(router, configuration):
    report = router.post(REPORT).mock(side_effect=httpx.ConnectError("down"))
    check = configuration_check.ConfigurationCheck(configuration)

    with mock.patch.object(configuration_check, "logger") as logger:
        check.run()
        check.run()

    assert report.call_count == 2
    assert logger.warning.call_count == 2
    assert "cannot check" in logger.warning.call_args.args[0]


def test_identity_not_registered_yet_postpones_the_check(router, configuration):
    router.get(IDENTITIES).mock(return_value=httpx.Response(200, json=[]))
    report = router.post(REPORT).mock(return_value=httpx.Response(200, json=status(False)))

    _, logger = run_check(configuration)

    assert report.call_count == 0
    logger.warning.assert_not_called()


def test_local_offering_is_not_checked(router):
    configuration = load(
        {
            "name": "Local",
            "waldur_api_url": "https://waldur.example.com/api/",
            "waldur_api_token": "token",
            "waldur_offering_uuid": UUID,
            "backend_type": "slurm",
        }
    )
    report = router.post(REPORT).mock(return_value=httpx.Response(200, json=status(True)))

    run_check(configuration)

    assert report.call_count == 0


def test_tick_runs_at_once_then_every_interval(configuration):
    check = configuration_check.ConfigurationCheck(configuration, interval=600)

    with mock.patch.object(check, "run") as run:
        check.tick(1000.0)
        check.tick(1500.0)
        check.tick(1600.0)

    assert run.call_count == 2


def test_interval_zero_disables_the_check(configuration):
    check = configuration_check.ConfigurationCheck(configuration, interval=0)

    with mock.patch.object(check, "run") as run:
        check.tick(1000.0)

    run.assert_not_called()


def test_describe_change_never_shows_a_value():
    assert configuration_check.describe_change(CHANGES[2]) == "backend setting allocation_prefix"
    assert configuration_check.describe_change(
        {"section": "component", "key": "gpu", "change": "removed", "fields": []}
    ) == "component gpu removed"


@pytest.mark.parametrize(
    "module_path",
    [
        "waldur_site_agent.polling_processing.agent_order_process",
        "waldur_site_agent.polling_processing.agent_report",
        "waldur_site_agent.polling_processing.agent_membership_sync",
    ],
)
def test_polling_loops_tick_the_check(module_path):
    module = importlib.import_module(module_path)
    with (
        mock.patch.object(module, "configuration_check") as check_module,
        mock.patch.object(module, "_process_offerings"),
        mock.patch.object(module, "touch_heartbeat"),
        mock.patch.object(module, "time") as mock_time,
        mock.patch(f"{module_path}.{'common_utils' if 'membership' in module_path else 'utils'}"),
    ):
        mock_time.time.return_value = 5000.0
        mock_time.sleep.side_effect = StopIteration("break")
        with pytest.raises(StopIteration):
            module.start(mock.Mock())

    check_module.ConfigurationCheck.return_value.tick.assert_called_once_with(5000.0)


@pytest.mark.parametrize("loop", ["_run_without_username_reconciliation", "_run_with_reconciliation"])
def test_event_loops_tick_the_check(loop):
    with (
        mock.patch.object(main, "configuration_check") as check_module,
        mock.patch.object(main, "touch_heartbeat"),
        mock.patch.object(main, "utils"),
        mock.patch.object(main, "time") as mock_time,
    ):
        mock_time.time.return_value = 5000.0
        mock_time.sleep.side_effect = StopIteration("break")
        with pytest.raises(StopIteration):
            getattr(main, loop)(mock.Mock())

    check_module.ConfigurationCheck.return_value.tick.assert_called_once_with(5000.0)


# --- identities that move, several offerings, bounded runs --------------------

OTHER_IDENTITY_UUID = "1d000000000000000000000000000002"
OTHER_REPORT = f"{IDENTITIES}{OTHER_IDENTITY_UUID}/report_configuration/"


def test_report_404_for_a_cached_identity_looks_it_up_again(router, configuration):
    check = configuration_check.ConfigurationCheck(configuration)
    report = router.post(REPORT).mock(return_value=httpx.Response(200, json=status(False)))
    with mock.patch.object(configuration_check, "logger"):
        check.run()
    # The identity was deleted and the agent registered it again.
    report.mock(return_value=httpx.Response(404, json={"detail": "Not found."}))
    router.get(IDENTITIES).mock(
        return_value=httpx.Response(200, json=[{"uuid": OTHER_IDENTITY_UUID}])
    )
    other = router.post(OTHER_REPORT).mock(return_value=httpx.Response(200, json=status(True)))

    with mock.patch.object(configuration_check, "logger") as logger:
        check.run()
        check.run()

    assert other.call_count == 2
    logger.info.assert_not_called()
    assert logger.warning.call_count == 2  # restart needed, on each run
    assert not check._unsupported


def test_report_404_for_an_identity_just_found_means_an_older_waldur(router, configuration):
    check = configuration_check.ConfigurationCheck(configuration)
    report = router.post(REPORT).mock(return_value=httpx.Response(200, json=status(False)))
    with mock.patch.object(configuration_check, "logger"):
        check.run()
    report.mock(return_value=httpx.Response(404, json={"detail": "Not found."}))

    with mock.patch.object(configuration_check, "logger") as logger:
        check.run()
        check.run()

    # Once with the cached UUID, once more after looking it up again; then never.
    assert report.call_count == 3
    assert logger.info.call_count == 1
    assert "does not tell" in logger.info.call_args.args[0]


def test_waldur_without_agent_identities_is_skipped(router, configuration):
    router.get(IDENTITIES).mock(return_value=httpx.Response(404))
    report = router.post(REPORT).mock(return_value=httpx.Response(200, json=status(False)))

    _, logger = run_check(configuration)

    assert report.call_count == 0
    assert logger.info.call_count == 1


def test_several_identities_are_warned_about(router, configuration):
    router.get(IDENTITIES).mock(
        return_value=httpx.Response(
            200, json=[{"uuid": IDENTITY_UUID}, {"uuid": OTHER_IDENTITY_UUID}]
        )
    )
    report = router.post(REPORT).mock(return_value=httpx.Response(200, json=status(False)))

    _, logger = run_check(configuration)

    assert report.call_count == 1
    assert logger.warning.call_count == 1
    assert "agent identities" in logger.warning.call_args.args[0]


def _more_offerings(configuration, *specs):
    """Copies of the loaded offering under other UUIDs (and Waldur URLs)."""
    (first,) = configuration.waldur_offerings
    for offering_uuid, api_url in specs:
        configuration.waldur_offerings.append(
            first.model_copy(
                update={
                    "waldur_offering_uuid": offering_uuid,
                    "name": f"Offering {offering_uuid[-1]}",
                    "waldur_api_url": api_url,
                }
            )
        )
    return configuration.waldur_offerings


def _identity_of(offering_uuid):
    """Each offering's identity is 1d...<last digit of the offering UUID>."""
    return "1d" + "0" * 29 + offering_uuid[-1]


def _by_offering(request):
    return httpx.Response(
        200, json=[{"uuid": _identity_of(request.url.params["offering_uuid"])}]
    )


def test_a_failing_offering_does_not_stop_the_next(router, configuration):
    _more_offerings(configuration, ("e2ef0000000000000000000000000008", API_URL_OTHER_SAME))
    router.get(IDENTITIES).mock(side_effect=_by_offering)
    failing = router.post(f"{IDENTITIES}{_identity_of(UUID)}/report_configuration/").mock(
        return_value=httpx.Response(500, text="boom")
    )
    next_one = router.post(f"{IDENTITIES}{_identity_of('8')}/report_configuration/").mock(
        return_value=httpx.Response(200, json=status(True))
    )

    _, logger = run_check(configuration)

    assert failing.call_count == 1
    assert next_one.call_count == 1
    messages = [call.args[0] % call.args[1:] for call in logger.warning.call_args_list]
    assert any("cannot check" in message for message in messages)
    assert any("restart needed" in message for message in messages)


API_URL_OTHER_SAME = "https://waldur.example.com/api/"
OTHER_WALDUR = "https://other-waldur.example.com/api/"


def test_unreachable_waldur_is_not_tried_again_for_its_other_offerings(router, configuration):
    _more_offerings(
        configuration,
        ("e2ef0000000000000000000000000008", API_URL_OTHER_SAME),
        ("e2ef0000000000000000000000000007", OTHER_WALDUR),
    )
    same = router.get(IDENTITIES).mock(side_effect=httpx.ConnectTimeout("slow"))
    other_identities = router.get(
        "https://other-waldur.example.com/api/marketplace-site-agent-identities/"
    ).mock(side_effect=_by_offering)
    other_report = router.post(
        "https://other-waldur.example.com/api/marketplace-site-agent-identities/"
        f"{_identity_of('7')}/report_configuration/"
    ).mock(return_value=httpx.Response(200, json=status(False)))

    _, logger = run_check(configuration)

    assert same.call_count == 1
    assert other_identities.call_count == 1
    assert other_report.call_count == 1
    assert logger.warning.call_count == 1


def test_run_stops_at_its_deadline(router, configuration):
    report = router.post(REPORT).mock(return_value=httpx.Response(200, json=status(False)))
    check = configuration_check.ConfigurationCheck(configuration)

    with mock.patch.object(configuration_check, "logger") as logger:
        check.run(deadline=0)

    assert report.call_count == 0
    assert "stopped" in logger.info.call_args.args[0]


def test_secret_looking_values_from_waldur_never_reach_the_log(router, configuration):
    leaky = status(True)
    leaky["changes"] = [
        {**CHANGES[2], "value": SECRET_LOOKING_VALUE, "old_value": SECRET_LOOKING_VALUE}
    ]
    report = router.post(REPORT).mock(return_value=httpx.Response(200, json=leaky))
    check = configuration_check.ConfigurationCheck(configuration)

    with mock.patch.object(configuration_check, "logger") as logger:
        check.run()
        report.mock(
            return_value=httpx.Response(500, text=f"error: {SECRET_LOOKING_VALUE}")
        )
        check.run()

    assert logger.warning.call_count == 2
    logged = json.dumps(
        [[str(arg) for arg in call.args] + [str(call.kwargs)] for call in logger.mock_calls]
    )
    assert "backend setting allocation_prefix" in logged
    assert SECRET_LOOKING_VALUE not in logged
