"""Tests for collecting and publishing a backend's software catalogue."""

import contextlib
import io
import json
import logging
import os
import sys
import unittest
import uuid
from unittest import mock

import httpx
import pytest
import respx
from waldur_api_client.client import AuthenticatedClient
from waldur_api_client.models import ServiceProvider

from tests.fixtures import OFFERING, user_me_api_response
from waldur_site_agent.backend import configure_logger, logger
from waldur_site_agent.backend.backends import BaseBackend
from waldur_site_agent.backend.structures import BackendResourceInfo
from waldur_site_agent.backend.software_catalog import (
    RequestableEntry,
    SharedCatalogAvailability,
    SoftwareCatalogBuilder,
    SoftwareCatalogReport,
    SoftwareCatalogSettings,
    get_settings,
)
from waldur_site_agent.common import software_catalog
from waldur_site_agent.common.processors import OfferingReportProcessor

BASE_URL = "https://waldur.example.com"
OFFERING_URL = f"{BASE_URL}/api/marketplace-provider-offerings/{OFFERING.uuid}/"
CATALOGS_URL = f"{BASE_URL}/api/marketplace-software-catalogs/"
PUSH_URL = f"{CATALOGS_URL}push_catalog/"
CLUSTER_UUID = str(uuid.uuid4())
CLUSTER_LINK_UUID = str(uuid.uuid4())
EESSI_UUID = str(uuid.uuid4())
EESSI_LINK_UUID = str(uuid.uuid4())
STAFF_TOKEN = "staff-token"  # noqa: S105
CUSTOMER_UUID = str(uuid.uuid4())

SETTINGS = SoftwareCatalogSettings(name="Cluster A software")


def _link(link_uuid, catalog_uuid, name, version, tracks_installation=False):
    return {
        "uuid": link_uuid,
        "catalog": {"uuid": catalog_uuid, "name": name, "version": version},
        "tracks_installation": tracks_installation,
    }


CLUSTER_LINK = _link(CLUSTER_LINK_UUID, CLUSTER_UUID, "Cluster A software", "current")
EESSI_LINK = _link(EESSI_LINK_UUID, EESSI_UUID, "EESSI", "2023.06")


def _report(shared=None):
    builder = SoftwareCatalogBuilder()
    builder.add_version("GROMACS", "2024.1", module_version="2024.1-foss-2023b")
    builder.add_requestable([RequestableEntry(package="CP2K", version="2025.1")])
    return builder.build(SETTINGS, shared)


def _eessi_availability():
    return SharedCatalogAvailability(
        catalog_name="EESSI",
        catalog_version="2023.06",
        items=[{"package": "GROMACS", "version": "2024.1-foss-2023b", "installed": True}],
    )


def _installed(report):
    return [
        (package["name"], version["module_version"] or version["version"], version["installed"])
        for package in report.catalog["packages"]
        for version in package["versions"]
    ]


def _json(route, index=-1):
    return json.loads(route.calls[index].request.content)


class TestSoftwareCatalogBuilder(unittest.TestCase):
    def test_merges_sources_into_one_catalogue(self):
        builder = SoftwareCatalogBuilder()
        builder.add_version(
            "GROMACS",
            "2024.1",
            module_version="2024.1-foss-2023b",
            homepage="https://www.gromacs.org/",
            categories=["chem"],
        )
        builder.add_version("GROMACS", "2024.1", description="Molecular dynamics")
        builder.add_version("GROMACS", "2024.1", module_version="2024.1-foss-2023b")

        report = builder.build(SETTINGS)

        assert report.catalog["name"] == "Cluster A software"
        assert report.catalog["version"] == "current"
        assert report.catalog["catalog_type"] == "binary_runtime"
        [package] = report.catalog["packages"]
        assert package["description"] == "Molecular dynamics"
        assert package["homepage"] == "https://www.gromacs.org/"
        assert package["categories"] == ["chem"]
        assert [(v["version"], v["module_version"]) for v in package["versions"]] == [
            ("2024.1", "2024.1-foss-2023b"),
            ("2024.1", ""),
        ]
        assert _installed(report) == [
            ("GROMACS", "2024.1-foss-2023b", True),
            ("GROMACS", "2024.1", True),
        ]

    def test_a_version_found_twice_keeps_the_targets_of_both(self):
        builder = SoftwareCatalogBuilder()
        first = {"target_type": "container", "target_name": "apptainer", "location": "/a.sif"}
        second = {"target_type": "container", "target_name": "oci", "location": "docker://t:1"}
        builder.add_version("tool", "1", targets=[first])
        builder.add_version("tool", "1", targets=[first, second])

        [package] = builder.build(SETTINGS).catalog["packages"]

        [version] = package["versions"]
        assert version["targets"] == [first, second]

    def test_shared_lists_for_one_catalogue_are_merged(self):
        def shared(version, items):
            return SharedCatalogAvailability(
                catalog_name="EESSI", catalog_version=version, items=items
            )

        def item(version, installed=True):
            return {"package": "GROMACS", "version": version, "installed": installed}

        report = SoftwareCatalogBuilder().build(
            SETTINGS,
            [
                shared("2023.06", [item("a", installed=False), item("b")]),
                shared("2025.06", [item("a")]),
                shared("2023.06", [item("a"), item("c")]),
            ],
        )

        assert [(s.catalog_version, s.items) for s in report.shared_availability] == [
            ("2023.06", [item("a"), item("b"), item("c")]),
            ("2025.06", [item("a")]),
        ]

    def test_blank_and_non_text_categories_are_dropped(self):
        builder = SoftwareCatalogBuilder()
        builder.add_version("tool", "1.0", categories=["  ", " bio ", 3, ""])

        [package] = builder.build(SETTINGS).catalog["packages"]

        assert package["categories"] == ["bio"]

    def test_requestable_entries_are_not_installed(self):
        builder = SoftwareCatalogBuilder()
        builder.add_version("GROMACS", "2024.1")
        builder.add_requestable(
            [
                RequestableEntry(package="CP2K", version="2025.1"),
                RequestableEntry(package="GROMACS", version="2024.1"),
            ]
        )

        report = builder.build(SETTINGS)

        assert [p["name"] for p in report.catalog["packages"]] == ["GROMACS", "CP2K"]
        assert _installed(report) == [("GROMACS", "2024.1", True), ("CP2K", "2025.1", False)]

    def test_installed_wins_over_an_earlier_requestable_entry(self):
        builder = SoftwareCatalogBuilder()
        builder.add_requestable([RequestableEntry(package="CP2K", version="2025.1")])
        builder.add_version("CP2K", "2025.1")

        assert _installed(builder.build(SETTINGS)) == [("CP2K", "2025.1", True)]

    def test_skips_entries_waldur_would_reject(self):
        builder = SoftwareCatalogBuilder()
        builder.add_version("", "1.0")
        builder.add_version("tool", "")
        builder.add_version("tool", "1" * 101)
        builder.add_version("x" * 201, "1.0")
        builder.add_version(
            "tool",
            "1.0",
            homepage="https://" + "a" * 200 + ".org",
            targets=[
                {"target_type": "container", "target_name": "apptainer", "location": "/a.sif"},
                {"target_type": "container", "target_name": "apptainer", "location": "/b.sif"},
                {"target_type": "container", "target_name": "n" * 101},
            ],
        )

        report = builder.build(SETTINGS)

        [package] = report.catalog["packages"]
        assert package["homepage"] == ""
        [version] = package["versions"]
        assert version["targets"] == [
            {"target_type": "container", "target_name": "apptainer", "location": "/a.sif"}
        ]

    def test_homepage_is_stripped_and_left_to_waldur_to_validate(self):
        builder = SoftwareCatalogBuilder()
        builder.add_version("tool", "1.0", homepage="  www.example.org  ")

        [package] = builder.build(SETTINGS).catalog["packages"]

        assert package["homepage"] == "www.example.org"

    def test_requestable_version_shadowed_by_an_installed_build_is_dropped(self):
        builder = SoftwareCatalogBuilder()
        builder.add_requestable(
            [
                RequestableEntry(package="GROMACS", version="2024.1"),
                RequestableEntry(package="CP2K", version="2025.1"),
            ]
        )
        builder.add_version("GROMACS", "2024.1", module_version="2024.1-foss-2023b")

        report = builder.build(SETTINGS)

        assert [p["name"] for p in report.catalog["packages"]] == ["GROMACS", "CP2K"]
        assert _installed(report) == [
            ("GROMACS", "2024.1-foss-2023b", True),
            ("CP2K", "2025.1", False),
        ]

    def test_only_requestable_entries_shadowed_by_installed_builds_leave_no_catalogue(self):
        builder = SoftwareCatalogBuilder()
        builder.add_version("tool", "1.0")
        builder.add_requestable([RequestableEntry(package="tool", version="1.0")])

        assert _installed(builder.build(SETTINGS)) == [("tool", "1.0", True)]

    def test_without_packages_there_is_no_cluster_catalogue(self):
        shared = [_eessi_availability()]

        report = SoftwareCatalogBuilder().build(SoftwareCatalogSettings(), shared)

        assert report.catalog is None
        assert report.shared_availability == shared

    def test_a_cluster_catalogue_needs_a_name(self):
        builder = SoftwareCatalogBuilder()
        builder.add_version("tool", "1.0")

        with pytest.raises(ValueError, match="software_catalog.name"):
            builder.build(SoftwareCatalogSettings())

    def test_settings_are_read_from_backend_settings(self):
        assert get_settings({}) is None
        assert get_settings({"software_catalog": {}}) is None
        settings = get_settings({"software_catalog": {"name": "A", "interval_hours": 6}})
        assert settings.interval_hours == 6
        assert settings.waldur_api_token == ""
        with pytest.raises(ValueError, match="catalog_type"):
            get_settings({"software_catalog": {"catalog_type": "binary"}})

    def test_upstream_catalogue_names_are_refused_in_any_case(self):
        for name in ("EESSI", "eessi", "Spack", "SPACK", " spack "):
            with pytest.raises(ValueError, match="loads from upstream"):
                get_settings({"software_catalog": {"name": name}})
        assert get_settings({"software_catalog": {"name": "EESSI mirror"}}).name == "EESSI mirror"
        # Trimmed as Waldur trims it, so the previous push is found by name.
        assert get_settings({"software_catalog": {"name": " Cluster A "}}).name == "Cluster A"


class TestSoftwareCatalogPublisher(unittest.TestCase):
    def setUp(self):
        respx.start()
        self.client = AuthenticatedClient(base_url=BASE_URL, token=OFFERING.api_token)
        self.offering = respx.get(OFFERING_URL).respond(
            200,
            json={"customer_uuid": CUSTOMER_UUID, "software_catalogs": [CLUSTER_LINK, EESSI_LINK]},
        )
        self.catalogs = respx.get(CATALOGS_URL).respond(200, json=[])
        self.push = respx.post(PUSH_URL).respond(
            202, json={"catalog_uuid": CLUSTER_UUID, "offering_catalog_uuid": CLUSTER_LINK_UUID}
        )
        self.update_link = respx.patch(f"{OFFERING_URL}update_software_catalog/").respond(
            200, json={}
        )
        self.availability = respx.post(f"{OFFERING_URL}set_software_availability/").respond(
            200, json={"installed": 1, "not_installed": 0, "unmatched": []}
        )

    def tearDown(self):
        respx.stop()

    def _publish(self, report, push_client=None):
        return software_catalog.SoftwareCatalogPublisher(
            self.client, OFFERING.uuid, push_client
        ).publish(report)

    def test_pushes_the_cluster_catalogue_with_its_installation_state(self):
        assert self._publish(_report([_eessi_availability()])) is True

        catalogs_params = self.catalogs.calls[0].request.url.params
        assert catalogs_params["name"] == "Cluster A software"
        assert catalogs_params["owner_customer_uuid"] == CUSTOMER_UUID
        assert "customer_uuid" not in catalogs_params
        pushed = _json(self.push)
        assert pushed["sync"] is True
        assert pushed["offering_uuid"] == OFFERING.uuid
        assert pushed["tracks_installation"] is True
        assert pushed["name"] == "Cluster A software"
        assert [
            (p["name"], v["module_version"] or v["version"], v["installed"])
            for p in pushed["packages"]
            for v in p["versions"]
        ] == [("GROMACS", "2024.1-foss-2023b", True), ("CP2K", "2025.1", False)]

        # Tracking is switched on with the data, never by a separate call.
        assert self.update_link.call_count == 0
        assert self.availability.call_count == 1
        assert _json(self.availability) == {
            "offering_catalog_uuid": EESSI_LINK_UUID,
            "tracks_installation": True,
            "sync": True,
            "items": [{"package": "GROMACS", "version": "2024.1-foss-2023b", "installed": True}],
        }

    def test_push_uses_the_staff_client(self):
        staff = AuthenticatedClient(base_url=BASE_URL, token=STAFF_TOKEN)

        self._publish(_report([_eessi_availability()]), push_client=staff)

        assert self.push.calls[0].request.headers["Authorization"] == f"Token {STAFF_TOKEN}"
        assert self.availability.calls[0].request.headers["Authorization"] == (
            f"Token {OFFERING.api_token}"
        )

    def test_staff_token_setting_builds_a_separate_client(self):
        settings = SoftwareCatalogSettings(name="A", waldur_api_token=STAFF_TOKEN)

        push_client = software_catalog.get_push_client(OFFERING, settings, self.client)

        assert push_client is not self.client
        assert push_client.token == STAFF_TOKEN
        assert software_catalog.get_push_client(OFFERING, SETTINGS, self.client) is self.client

    def test_previous_load_error_is_logged(self):
        self.catalogs.respond(
            200,
            json=[
                {
                    "name": "Cluster A software 2",
                    "version": "current",
                    "catalog_type": "binary_runtime",
                    "update_errors": "other catalogue",
                },
                {
                    "name": "Cluster A software",
                    "version": "current",
                    "catalog_type": "binary_runtime",
                    "update_errors": "bad target",
                },
            ],
        )

        with self.assertLogs("waldur_site_agent", level="WARNING") as logs:
            assert self._publish(_report()) is True

        assert self.push.call_count == 1
        assert any("bad target" in message for message in logs.output)
        assert not any("other catalogue" in message for message in logs.output)

    def test_previous_push_is_looked_up_in_the_offering_organization_only(self):
        # Waldur lists every organization's catalogues; only the owner filter
        # keeps another organization's catalogue of the same name out.
        other_organization = {
            "name": "Cluster A software",
            "version": "current",
            "catalog_type": "binary_runtime",
            "update_errors": "another organization's load failure",
        }
        self.catalogs.mock(
            side_effect=lambda request: httpx.Response(
                200,
                json=[]
                if request.url.params.get("owner_customer_uuid") == CUSTOMER_UUID
                else [other_organization],
            )
        )

        with self.assertNoLogs("waldur_site_agent", level="WARNING"):
            assert self._publish(_report()) is True

        assert self.push.call_count == 1

    def test_without_the_organization_the_previous_push_is_not_looked_up(self):
        self.offering.respond(200, json={"software_catalogs": [CLUSTER_LINK, EESSI_LINK]})

        assert self._publish(_report()) is True

        assert self.catalogs.call_count == 0
        assert self.push.call_count == 1

    def test_a_failed_organization_lookup_still_pushes(self):
        self.offering.respond(500, text="boom")

        assert self._publish(_report()) is True

        assert self.catalogs.call_count == 0
        assert self.push.call_count == 1

    def test_rejected_push_is_logged_and_shared_availability_still_sent(self):
        self.push.respond(400, json={"packages": ["Package names must be unique."]})

        with self.assertLogs("waldur_site_agent", level="WARNING") as logs:
            assert self._publish(_report([_eessi_availability()])) is False

        assert self.availability.call_count == 1
        assert _json(self.availability)["offering_catalog_uuid"] == EESSI_LINK_UUID
        assert any("Package names must be unique" in message for message in logs.output)

    def test_without_shared_catalogues_only_the_push_is_sent(self):
        assert self._publish(_report()) is True

        assert self.push.call_count == 1
        # The one offering read is the organization, for the previous push.
        assert self.offering.call_count == 1
        assert self.offering.calls[0].request.url.params["field"] == "customer_uuid"
        assert self.availability.call_count == 0

    def test_shared_catalogue_that_is_not_linked_is_logged(self):
        self.offering.respond(200, json={"software_catalogs": [CLUSTER_LINK]})
        report = SoftwareCatalogReport(shared_availability=[_eessi_availability()])

        with self.assertLogs("waldur_site_agent", level="WARNING") as logs:
            assert self._publish(report) is False

        assert self.push.call_count == 0
        assert self.availability.call_count == 0
        assert any("no catalogue EESSI 2023.06 is linked" in message for message in logs.output)

    def test_pushed_catalogue_is_never_taken_for_a_shared_one(self):
        self.offering.respond(
            200,
            json={"software_catalogs": [_link(CLUSTER_LINK_UUID, CLUSTER_UUID, "EESSI", "2023.06")]},
        )

        with self.assertLogs("waldur_site_agent", level="WARNING"):
            assert self._publish(_report([_eessi_availability()])) is False

        assert self.availability.call_count == 0

    def test_several_linked_versions_need_a_catalogue_version(self):
        other = _link(str(uuid.uuid4()), str(uuid.uuid4()), "EESSI", "2025.06")
        self.offering.respond(200, json={"software_catalogs": [EESSI_LINK, other]})
        unversioned = SharedCatalogAvailability(catalog_name="EESSI", items=[])

        with self.assertLogs("waldur_site_agent", level="WARNING") as logs:
            self._publish(SoftwareCatalogReport(shared_availability=[unversioned]))
        assert self.availability.call_count == 0
        assert any("must name the catalogue version" in message for message in logs.output)

        self._publish(SoftwareCatalogReport(shared_availability=[_eessi_availability()]))
        assert _json(self.availability)["offering_catalog_uuid"] == EESSI_LINK_UUID

    def test_push_answer_without_a_catalogue_uuid_is_logged(self):
        self.push.respond(202, text="accepted")

        with self.assertLogs("waldur_site_agent", level="WARNING") as logs:
            assert self._publish(_report([_eessi_availability()])) is False

        assert any("returned no JSON" in message for message in logs.output)
        assert _json(self.availability)["offering_catalog_uuid"] == EESSI_LINK_UUID

        self.push.respond(202, json={})
        with self.assertLogs("waldur_site_agent", level="WARNING") as logs:
            assert self._publish(_report()) is False
        assert any("no catalog_uuid" in message for message in logs.output)

    def test_unmatched_items_are_logged(self):
        self.availability.respond(
            200,
            json={
                "installed": 0,
                "not_installed": 0,
                "unmatched": [{"package": "GROMACS", "version": "9", "installed": True}],
            },
        )

        with self.assertLogs("waldur_site_agent", level="WARNING") as logs:
            self._publish(SoftwareCatalogReport(shared_availability=[_eessi_availability()]))

        assert any("1 items name no version" in message for message in logs.output)


class TestDryRunPayload(unittest.TestCase):
    def test_lists_everything_that_would_be_sent(self):
        payload = software_catalog.dry_run_payload(
            _report([_eessi_availability()]), OFFERING.uuid
        )

        assert payload["push_catalog"]["sync"] is True
        assert payload["push_catalog"]["offering_uuid"] == OFFERING.uuid
        assert payload["push_catalog"]["tracks_installation"] is True
        assert [entry["catalog_name"] for entry in payload["set_software_availability"]] == [
            "EESSI"
        ]

    def _run_cli(self, backend, *args):
        offering = OFFERING.model_copy(
            update={
                "backend_settings": {
                    **OFFERING.backend_settings,
                    "software_catalog": {"name": "Cluster A software"},
                }
            }
        )
        configuration = mock.Mock(waldur_offerings=[offering])
        with contextlib.ExitStack() as stack:
            stack.enter_context(
                mock.patch.object(
                    software_catalog.utils, "load_configuration", return_value=configuration
                )
            )
            stack.enter_context(
                mock.patch.object(
                    software_catalog.utils, "get_backend_for_offering", return_value=(backend, "1")
                )
            )
            stack.enter_context(
                mock.patch.object(software_catalog.utils, "get_client_for_offering")
            )
            stack.enter_context(
                mock.patch("sys.argv", ["waldur_site_agent_software_catalog", *args])
            )
            stack.enter_context(mock.patch.dict(os.environ))
            software_catalog.main()

    def test_cli_exits_non_zero_when_publishing_fails(self):
        backend = mock.MagicMock(spec=BaseBackend)
        backend.get_software_catalog.return_value = _report()

        with mock.patch.object(
            software_catalog.SoftwareCatalogPublisher, "publish", return_value=False
        ):
            with pytest.raises(SystemExit) as exit_:
                self._run_cli(backend)

        assert exit_.value.code == 1

    def test_cli_reports_an_unexpected_publish_error(self):
        backend = mock.MagicMock(spec=BaseBackend)
        backend.get_software_catalog.return_value = _report()

        with mock.patch.object(
            software_catalog.SoftwareCatalogPublisher, "publish", side_effect=KeyError("uuid")
        ):
            with self.assertLogs("waldur_site_agent", level="ERROR"):
                with pytest.raises(SystemExit) as exit_:
                    self._run_cli(backend)

        assert exit_.value.code == 1

    def test_cli_rejects_a_malformed_offering_uuid(self):
        with pytest.raises(SystemExit) as exit_:
            with mock.patch("sys.stderr", io.StringIO()):
                self._run_cli(mock.MagicMock(spec=BaseBackend), "-o", "not-a-uuid")

        assert exit_.value.code == 2

    def test_cli_prints_the_payload_without_calling_waldur(self):
        offering = OFFERING.model_copy(
            update={
                "backend_settings": {
                    **OFFERING.backend_settings,
                    "software_catalog": {"name": "Cluster A software"},
                }
            }
        )
        configuration = mock.Mock(waldur_offerings=[offering])
        backend = mock.MagicMock(spec=BaseBackend)
        backend.get_software_catalog.return_value = _report()
        stdout = io.StringIO()

        with contextlib.ExitStack() as stack:
            router = stack.enter_context(respx.mock(assert_all_called=False))
            load_configuration = stack.enter_context(
                mock.patch.object(
                    software_catalog.utils, "load_configuration", return_value=configuration
                )
            )
            stack.enter_context(
                mock.patch.object(
                    software_catalog.utils, "get_backend_for_offering", return_value=(backend, "1")
                )
            )
            stack.enter_context(
                mock.patch("sys.argv", ["waldur_site_agent_software_catalog", "--dry-run"])
            )
            stack.enter_context(mock.patch("sys.stdout", stdout))
            stack.enter_context(mock.patch.dict(os.environ))
            software_catalog.main()
            # The on-demand command never refreshes the daemon's heartbeat.
            assert os.environ["WALDUR_SITE_AGENT_HEARTBEAT_PATH"] == os.devnull

        assert router.calls.call_count == 0
        # Logs go to stderr, so the payload on stdout can be piped to jq.
        assert load_configuration.call_args.kwargs["log_stream"] is sys.stderr
        printed = json.loads(stdout.getvalue())
        assert printed["offering"] == offering.name
        assert printed["push_catalog"]["name"] == "Cluster A software"


def test_logger_writes_to_the_stream_it_is_given():
    root = logging.getLogger()
    handlers, level = root.handlers[:], root.level
    stream, stdout = io.StringIO(), io.StringIO()
    try:
        with mock.patch("sys.stdout", stdout):
            configure_logger("INFO", stream)
            logger.info("catalogue log line")
    finally:
        root.handlers[:] = handlers
        root.setLevel(level)

    assert "catalogue log line" in stream.getvalue()
    assert stdout.getvalue() == ""


class TestReportCycle(unittest.TestCase):
    """The catalogue is published by report mode, after usage and best effort."""

    BACKEND_ID = "test-allocation-01"

    def setUp(self):
        software_catalog._last_collection.clear()
        respx.start()
        self.resource_uuid = str(uuid.uuid4())
        self.waldur_resource = {
            "uuid": self.resource_uuid,
            "name": "test-alloc-01",
            "backend_id": self.BACKEND_ID,
            "state": "OK",
        }
        self.client = AuthenticatedClient(base_url=BASE_URL, token=OFFERING.api_token)
        self.backend = mock.MagicMock(spec=BaseBackend)
        self.backend.backend_type = "slurm"
        self.backend.supports_decreasing_usage = False
        self.backend.backend_components = {
            "cpu": {
                "limit": 10,
                "measured_unit": "k-Hours",
                "unit_factor": 60000,
                "accounting_type": "usage",
                "label": "CPU",
            },
        }
        self.backend.timezone = ""
        self.backend.get_software_catalog.return_value = SoftwareCatalogReport(
            shared_availability=[_eessi_availability()]
        )
        self.backend.pull_resource.return_value = BackendResourceInfo(
            backend_id=self.BACKEND_ID, usage={"TOTAL_ACCOUNT_USAGE": {"cpu": 10}}
        )

        respx.get(f"{BASE_URL}/api/users/me/").respond(
            200, json=user_me_api_response(base_url=BASE_URL, username="test-user")
        )
        respx.get(OFFERING_URL).respond(
            200,
            json={
                "components": [{"type": "cpu"}],
                "customer_uuid": str(uuid.uuid4()),
                "software_catalogs": [EESSI_LINK],
            },
        )
        self.resources = respx.get(f"{BASE_URL}/api/marketplace-provider-resources/").respond(
            200, json=[self.waldur_resource]
        )
        respx.get(f"{BASE_URL}/api/marketplace-provider-resources/{self.resource_uuid}/").respond(
            200, json=self.waldur_resource
        )
        respx.get(f"{BASE_URL}/api/marketplace-service-providers/").respond(
            200, json=[ServiceProvider(uuid=uuid.uuid4()).to_dict()]
        )
        respx.get(f"{BASE_URL}/api/marketplace-component-usages/").respond(200, json=[])
        respx.get(f"{BASE_URL}/api/marketplace-component-user-usages/").respond(200, json=[])
        respx.get(f"{BASE_URL}/api/marketplace-offering-users/").respond(200, json=[])
        self.set_usage = respx.post(
            f"{BASE_URL}/api/marketplace-component-usages/set_usage/"
        ).respond(201, json={})
        self.availability = respx.post(f"{OFFERING_URL}set_software_availability/").respond(
            200, json={"installed": 1, "not_installed": 0, "unmatched": []}
        )

    def tearDown(self):
        respx.stop()
        software_catalog._last_collection.clear()

    def _run(self, backend_settings):
        offering = OFFERING.model_copy(update={"backend_settings": backend_settings})
        OfferingReportProcessor(
            offering,
            self.client,
            resource_backend=self.backend,
            resource_backend_version="test",
        ).process_offering()

    def _with_catalog(self, **section):
        return {**OFFERING.backend_settings, "software_catalog": {"name": "A", **section}}

    def test_without_a_section_nothing_is_collected_or_sent(self):
        self._run(OFFERING.backend_settings)

        self.backend.get_software_catalog.assert_not_called()
        assert self.availability.call_count == 0
        assert self.set_usage.call_count == 1

    def test_collects_once_per_interval(self):
        settings = self._with_catalog(interval_hours=24)

        self._run(settings)
        self._run(settings)

        self.backend.get_software_catalog.assert_called_once()
        assert self.availability.call_count == 1
        assert self.set_usage.call_count == 2

    def test_collects_again_after_the_interval(self):
        settings = self._with_catalog(interval_hours=1)

        with mock.patch.object(software_catalog.time, "monotonic", return_value=1000.0):
            self._run(settings)
        with mock.patch.object(software_catalog.time, "monotonic", return_value=1000.0 + 3599):
            self._run(settings)
        with mock.patch.object(software_catalog.time, "monotonic", return_value=1000.0 + 3600):
            self._run(settings)

        assert self.backend.get_software_catalog.call_count == 2

    def test_collection_failure_is_logged_and_usage_still_reported(self):
        self.backend.get_software_catalog.side_effect = RuntimeError("spider failed")

        with self.assertLogs("waldur_site_agent", level="ERROR") as logs:
            self._run(self._with_catalog())

        assert self.set_usage.call_count == 1
        assert self.availability.call_count == 0
        assert any("software catalogue" in message for message in logs.output)

    def test_failing_push_is_logged_and_usage_still_reported(self):
        self.availability.respond(500, text="boom")

        with self.assertLogs("waldur_site_agent", level="WARNING") as logs:
            self._run(self._with_catalog())

        assert self.set_usage.call_count == 1
        assert any("boom" in message for message in logs.output)

    def test_a_backend_that_collects_nothing_is_logged(self):
        self.backend.get_software_catalog.return_value = None

        with self.assertLogs("waldur_site_agent", level="INFO") as logs:
            self._run(self._with_catalog())

        assert self.availability.call_count == 0
        assert any("does not collect software" in message for message in logs.output)

    def test_published_when_the_offering_has_no_resources(self):
        self.resources.respond(200, json=[])

        self._run(self._with_catalog())

        self.backend.get_software_catalog.assert_called_once()
        assert self.availability.call_count == 1

    def test_the_staff_push_client_is_closed_after_publishing(self):
        staff = AuthenticatedClient(base_url=BASE_URL, token=STAFF_TOKEN)

        with mock.patch.object(software_catalog, "get_push_client", return_value=staff):
            self._run(self._with_catalog(waldur_api_token=STAFF_TOKEN))

        assert staff.get_httpx_client().is_closed
        assert not self.client.get_httpx_client().is_closed
