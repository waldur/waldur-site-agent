"""Tests for collecting the cluster's software catalogue."""

import json
import subprocess
import sys
from pathlib import Path
from unittest import mock

import httpx
import pytest
import respx
from waldur_site_agent.backend.exceptions import BackendError
from waldur_site_agent.common import healthz
from waldur_site_agent_slurm import software_catalog
from waldur_site_agent_slurm.backend import SlurmBackend
from waldur_site_agent_slurm.schemas import (
    ContainersSource,
    EessiSource,
    LmodSpiderSource,
    SlurmBackendSettingsSchema,
    SlurmSoftwareCatalogSettings,
)

FIXTURES = Path(__file__).parent / "software_catalog_fixtures"
SPIDER = json.loads((FIXTURES / "spider.json").read_text())
EESSI_METADATA = str(FIXTURES / "eessi_api_metadata_software.json")
# Module directories that exist; spider itself is mocked.
MODULEPATH = [str(FIXTURES), str(FIXTURES.parent)]

BACKEND_SETTINGS = {
    "default_account": "root",
    "customer_prefix": "hpc_",
    "project_prefix": "hpc_",
    "allocation_prefix": "hpc_",
}


def _settings(*sources, **fields):
    return SlurmSoftwareCatalogSettings.model_validate(
        {"name": "Cluster A software", "sources": list(sources), **fields}
    )


def _spider_returns(output):
    return mock.patch.object(
        software_catalog, "run_with_heartbeat", return_value=json.dumps(output)
    )


def _versions(report):
    """Versions by package, keyed as Waldur keys them: module version, else version."""
    return {
        package["name"]: [
            version["module_version"] or version["version"] for version in package["versions"]
        ]
        for package in report.catalog["packages"]
    }


def _availability(report):
    return [
        {
            "package": package["name"],
            "version": version["module_version"] or version["version"],
            "installed": version["installed"],
        }
        for package in report.catalog["packages"]
        for version in package["versions"]
    ]


class TestLmodSpider:
    SOURCE = {"type": "lmod_spider", "modulepath": MODULEPATH}

    def test_publishes_every_visible_module(self):
        with _spider_returns(SPIDER):
            report = software_catalog.collect(_settings(self.SOURCE))

        assert _versions(report) == {
            "GROMACS": ["2024.1-foss-2023b", "2023.3-foss-2023a"],
            "Python": ["3.11.3-GCCcore-12.3.0"],
            "tools/jq": ["1.7.1"],
        }
        gromacs, python, jq = report.catalog["packages"]
        assert gromacs["description"].startswith("GROMACS is a versatile package")
        assert gromacs["homepage"] == "https://www.gromacs.org"
        assert gromacs["categories"] == ["bio"]
        assert gromacs["versions"][0]["module_version"] == "2024.1-foss-2023b"
        assert python["homepage"] == "https://python.org/"
        assert python["categories"] == ["lang", "tools"]
        assert jq["description"] == ""
        assert all(item["installed"] for item in _availability(report))

    def test_easybuild_module_versions_carry_their_release_as_version(self):
        with _spider_returns(SPIDER):
            report = software_catalog.collect(_settings(self.SOURCE))

        gromacs = report.catalog["packages"][0]
        assert [(v["version"], v["module_version"]) for v in gromacs["versions"]] == [
            ("2024.1", "2024.1-foss-2023b"),
            ("2023.3", "2023.3-foss-2023a"),
        ]

    @pytest.mark.parametrize(
        ("module_version", "release"),
        [
            ("2024.1-foss-2023b", "2024.1"),
            ("2024.1-foss-2023b-CUDA-12.1.1", "2024.1"),
            ("2021.9.0-intel-compilers-2023.1.0", "2021.9.0"),
            ("3.12.3", "3.12.3"),
            ("1.7.1", "1.7.1"),
        ],
    )
    def test_release_of_a_module_version(self, module_version, release):
        assert software_catalog.release_version(module_version) == release

    def test_requestable_release_is_shadowed_by_its_installed_build(self):
        settings = _settings(
            self.SOURCE, requestable=[{"package": "GROMACS", "version": "2024.1"}]
        )
        with _spider_returns(SPIDER):
            report = software_catalog.collect(settings)

        gromacs = report.catalog["packages"][0]
        assert [v["module_version"] for v in gromacs["versions"]] == [
            "2024.1-foss-2023b",
            "2023.3-foss-2023a",
        ]
        assert all(v["installed"] for v in gromacs["versions"])

    def test_modules_without_a_version_are_skipped_with_a_warning(self, caplog):
        spider = {**SPIDER, "matlab": {"/apps/modules/all/matlab.lua": {"fullName": "matlab"}}}

        with _spider_returns(spider):
            report = software_catalog.collect(_settings(self.SOURCE))

        assert "matlab" not in _versions(report)
        assert "Skipping 1 modules without a version: matlab" in caplog.text

    def test_fields_that_are_not_text_are_ignored(self):
        spider = {"tool": {"/m/tool/1.0.lua": {"Version": "1.0", "Description": ["a"], "URL": 3}}}

        with _spider_returns(spider):
            report = software_catalog.collect(_settings(self.SOURCE))

        [package] = report.catalog["packages"]
        assert package["description"] == ""
        assert package["homepage"] == ""

    def test_nothing_found_fails_even_with_requestable_entries(self):
        settings = _settings(self.SOURCE, requestable=[{"package": "CP2K", "version": "2025.1"}])

        with _spider_returns({}):
            with pytest.raises(BackendError, match="lmod_spider software source found nothing"):
                software_catalog.collect(settings)

    def test_missing_module_directory_fails_the_collection(self, tmp_path):
        source = {"type": "lmod_spider", "modulepath": [str(tmp_path / "unmounted")]}

        with _spider_returns(SPIDER) as run:
            with pytest.raises(BackendError, match="missing or empty"):
                software_catalog.collect(_settings(source))

        run.assert_not_called()

    def test_empty_module_directory_fails_the_collection(self, tmp_path):
        (tmp_path / "unmounted").mkdir()
        source = {"type": "lmod_spider", "modulepath": [*MODULEPATH, str(tmp_path / "unmounted")]}

        with _spider_returns(SPIDER) as run:
            with pytest.raises(BackendError, match="missing or empty"):
                software_catalog.collect(_settings(source))

        run.assert_not_called()

    def test_version_comes_from_the_module_name_not_whatis(self):
        builds = {
            f"/m/GROMACS/2024.1-foss-{toolchain}.lua": {
                "Version": "2024.1",
                "fullName": f"GROMACS/2024.1-foss-{toolchain}",
            }
            for toolchain in ("2023a", "2023b")
        }

        with _spider_returns({"GROMACS": builds}):
            report = software_catalog.collect(_settings(self.SOURCE))

        assert _versions(report) == {"GROMACS": ["2024.1-foss-2023a", "2024.1-foss-2023b"]}

    def test_a_removed_module_is_absent_from_the_next_collection(self):
        trimmed = {name: dict(files) for name, files in SPIDER.items()}
        del trimmed["GROMACS"]["/apps/modules/all/GROMACS/2023.3-foss-2023a.lua"]

        with _spider_returns(trimmed):
            report = software_catalog.collect(_settings(self.SOURCE))

        assert _versions(report)["GROMACS"] == ["2024.1-foss-2023b"]

    def test_hidden_modules_can_be_included(self):
        with _spider_returns(SPIDER):
            report = software_catalog.collect(_settings({**self.SOURCE, "include_hidden": True}))

        assert _versions(report)["Python"] == ["3.11.3-GCCcore-12.3.0", "3.10.4-GCCcore-11.3.0"]

    def test_runs_spider_from_lmod_dir_on_the_module_path(self, monkeypatch):
        monkeypatch.setenv("LMOD_DIR", "/usr/share/lmod/lmod/libexec")

        with _spider_returns({}) as run:
            software_catalog.run_spider(LmodSpiderSource(**self.SOURCE))

        assert run.call_args.args == (
            [
                "/usr/share/lmod/lmod/libexec/spider",
                "-o",
                "spider-json",
                ":".join(MODULEPATH),
            ],
            600,
        )

    def test_configured_spider_command_wins(self, monkeypatch):
        monkeypatch.setenv("LMOD_DIR", "/usr/share/lmod/lmod/libexec")
        source = LmodSpiderSource(**self.SOURCE, spider_command="/opt/lmod/spider")

        with _spider_returns({}) as run:
            software_catalog.run_spider(source)

        assert run.call_args.args[0][0] == "/opt/lmod/spider"

    @pytest.mark.parametrize(
        ("error", "message"),
        [
            (subprocess.CalledProcessError(1, "spider", stderr="lua error"), "lua error"),
            (subprocess.TimeoutExpired("spider", 600), "did not finish"),
            (FileNotFoundError("spider"), "not found"),
        ],
    )
    def test_spider_failure_fails_the_collection(self, error, message):
        with mock.patch.object(software_catalog, "run_with_heartbeat", side_effect=error):
            with pytest.raises(BackendError, match=message):
                software_catalog.collect(_settings(self.SOURCE))

    def test_invalid_json_fails_the_collection(self):
        with mock.patch.object(
            software_catalog, "run_with_heartbeat", return_value="Lmod Warning: …"
        ):
            with pytest.raises(BackendError, match="invalid JSON"):
                software_catalog.collect(_settings(self.SOURCE))


class TestRunWithHeartbeat:
    def test_returns_stdout_only(self):
        script = "import sys; print('[1]'); print('warning', file=sys.stderr)"

        assert software_catalog.run_with_heartbeat([sys.executable, "-c", script], 10) == "[1]\n"

    def test_failure_carries_stderr(self):
        script = "import sys; print('lua error', file=sys.stderr); sys.exit(3)"

        with pytest.raises(subprocess.CalledProcessError) as error:
            software_catalog.run_with_heartbeat([sys.executable, "-c", script], 10)

        assert error.value.returncode == 3
        assert "lua error" in error.value.stderr

    def test_touches_the_heartbeat_while_it_runs_and_stops_at_the_timeout(self):
        script = "import time; time.sleep(5)"

        with mock.patch.object(healthz, "HEARTBEAT_INTERVAL_SECONDS", 0.1):
            with mock.patch.object(healthz, "touch_heartbeat") as heartbeat:
                with pytest.raises(subprocess.TimeoutExpired):
                    software_catalog.run_with_heartbeat([sys.executable, "-c", script], 0.5)

        assert heartbeat.call_count >= 3


class TestContainers:
    @pytest.mark.parametrize(
        ("stem", "expected"),
        [
            ("gromacs_2024.1", ("gromacs", "2024.1")),
            ("my_tool_v1.2-cuda", ("my_tool", "v1.2-cuda")),
            ("pytorch_latest", ("pytorch", "latest")),
            ("my_tool", ("my_tool", "latest")),
            ("tool", ("tool", "latest")),
        ],
    )
    def test_parses_image_file_names(self, stem, expected):
        assert software_catalog.parse_sif_name(stem) == expected

    @pytest.mark.parametrize(
        ("reference", "expected"),
        [
            ("docker://ghcr.io/org/gromacs:2024.1", ("gromacs", "2024.1")),
            ("docker://registry:5000/tool", ("tool", "latest")),
            ("oras://ghcr.io/org/tool@sha256:abc", ("tool", "sha256:abc")),
            ("ubuntu:24.04", ("ubuntu", "24.04")),
        ],
    )
    def test_parses_image_references(self, reference, expected):
        assert software_catalog.parse_image_reference(reference) == expected

    def test_one_package_per_image_and_one_version_per_tag(self, tmp_path):
        (tmp_path / "gromacs_2024.1.sif").touch()
        (tmp_path / "gromacs_2023.3.sif").touch()
        (tmp_path / "my_tool.sif").touch()
        (tmp_path / "notes.txt").touch()
        (tmp_path / "nested").mkdir()
        (tmp_path / "nested" / "lammps_2Aug2023.sif").touch()
        source = {
            "type": "containers",
            "paths": [str(tmp_path)],
            "images": ["docker://ghcr.io/org/gromacs:2025.0"],
        }

        report = software_catalog.collect(_settings(source))

        assert _versions(report) == {
            "gromacs": ["2023.3", "2024.1", "2025.0"],
            "my_tool": ["latest"],
        }
        gromacs = report.catalog["packages"][0]
        assert gromacs["versions"][0]["targets"] == [
            {
                "target_type": "container",
                "target_name": "apptainer",
                "location": str(tmp_path / "gromacs_2023.3.sif"),
            }
        ]
        assert gromacs["versions"][2]["targets"] == [
            {
                "target_type": "container",
                "target_name": "oci",
                "location": "docker://ghcr.io/org/gromacs:2025.0",
            }
        ]

    def test_pattern_without_an_extension_keeps_the_whole_name(self, tmp_path):
        (tmp_path / "tool_1.2").touch()
        (tmp_path / "gromacs_2024.1.img").touch()

        star = software_catalog.collect(
            _settings({"type": "containers", "paths": [str(tmp_path)], "pattern": "*"})
        )
        img = software_catalog.collect(
            _settings({"type": "containers", "paths": [str(tmp_path)], "pattern": "*.img"})
        )

        assert _versions(star) == {"tool": ["1.2"], "gromacs": ["2024.1.img"]}
        assert _versions(img) == {"gromacs": ["2024.1"]}

    def test_character_class_in_the_extension_keeps_the_whole_name(self, tmp_path):
        (tmp_path / "tool_1.2.sif").touch()

        report = software_catalog.collect(
            _settings({"type": "containers", "paths": [str(tmp_path)], "pattern": "*.[sS][iI][fF]"})
        )

        assert _versions(report) == {"tool": ["1.2.sif"]}

    def test_empty_directory_fails_the_collection(self, tmp_path):
        source = {"type": "containers", "paths": [str(tmp_path)]}

        with pytest.raises(BackendError, match="No container images match"):
            software_catalog.collect(_settings(source))

    def test_one_empty_path_among_several_fails_the_collection(self, tmp_path):
        (tmp_path / "apps").mkdir()
        (tmp_path / "apps" / "gromacs_2024.1.sif").touch()
        (tmp_path / "project").mkdir()
        source = {
            "type": "containers",
            "paths": [str(tmp_path / "apps"), str(tmp_path / "project")],
        }

        with pytest.raises(BackendError, match="project"):
            software_catalog.collect(_settings(source))

    def test_needs_paths_or_images(self):
        with pytest.raises(ValueError, match="paths or images"):
            ContainersSource(type="containers")

    def test_images_alone_need_no_paths(self):
        source = {"type": "containers", "images": ["docker://ghcr.io/org/tool:1.2"]}

        assert _versions(software_catalog.collect(_settings(source))) == {"tool": ["1.2"]}

    def test_recursive_search(self, tmp_path):
        (tmp_path / "nested").mkdir()
        (tmp_path / "nested" / "lammps_2Aug2023.sif").touch()

        report = software_catalog.collect(
            _settings({"type": "containers", "paths": [str(tmp_path)], "recursive": True})
        )

        assert _versions(report) == {"lammps": ["2Aug2023"]}

    def test_missing_directory_fails_the_collection(self, tmp_path):
        source = ContainersSource(type="containers", paths=[str(tmp_path / "missing")])

        with pytest.raises(BackendError, match="does not exist"):
            software_catalog.collect_containers(source, mock.Mock())


class TestEessi:
    def test_availability_marks_the_locally_present_builds(self):
        source = {"type": "eessi", "metadata": EESSI_METADATA, "eessi_version": "2023.06"}

        report = software_catalog.collect(_settings(source))

        assert report.catalog is None
        [shared] = report.shared_availability
        assert shared.catalog_name == "EESSI"
        assert shared.catalog_version == "2023.06"
        assert shared.items == [
            {"package": "GROMACS", "version": "2024.1-foss-2023b", "installed": True},
            {"package": "GROMACS", "version": "2024.1-foss-2023b-CUDA-12.1.1", "installed": True},
            {"package": "SiteTool", "version": "1.0-GCC-13.2.0", "installed": True},
        ]

    def test_availability_for_one_cpu_target(self):
        source = EessiSource(
            type="eessi",
            metadata=EESSI_METADATA,
            eessi_version="2023.06",
            cpu_arch="x86_64/amd/zen3",
        )

        shared = software_catalog.eessi_availability(source)

        assert [item["version"] for item in shared.items] == [
            "2024.1-foss-2023b",
            "1.0-GCC-13.2.0",
        ]

    def test_availability_sources_for_one_catalogue_send_one_list(self):
        # Each list is sent with sync: a second one would unmark the first one's builds.
        settings = _settings(
            {
                "type": "eessi",
                "metadata": EESSI_METADATA,
                "eessi_version": "2023.06",
                "cpu_arch": "x86_64/amd/zen3",
            },
            {
                "type": "eessi",
                "metadata": EESSI_METADATA,
                "eessi_version": "2023.06",
                "cpu_arch": "x86_64/amd/zen4",
            },
        )

        report = software_catalog.collect(settings)

        [shared] = report.shared_availability
        assert [item["version"] for item in shared.items] == [
            "2024.1-foss-2023b",
            "1.0-GCC-13.2.0",
            "2024.1-foss-2023b-CUDA-12.1.1",
        ]

    def test_owned_sources_for_two_cpu_targets_keep_both_targets(self):
        settings = _settings(
            *(
                {
                    "type": "eessi",
                    "metadata": EESSI_METADATA,
                    "mode": "owned",
                    "eessi_version": "2023.06",
                    "cpu_arch": arch,
                }
                for arch in ("x86_64/amd/zen3", "aarch64/neoverse_v1")
            )
        )

        report = software_catalog.collect(settings)

        gromacs = report.catalog["packages"][0]
        assert [t["metadata"]["full_arch"] for t in gromacs["versions"][0]["targets"]] == [
            "x86_64/amd/zen3",
            "aarch64/neoverse_v1",
        ]

    def test_cluster_catalogue_cannot_take_the_shared_catalogues_name(self):
        source = {
            "type": "eessi",
            "metadata": EESSI_METADATA,
            "eessi_version": "2023.06",
            "catalog_name": "EESSI mirror",
        }

        with pytest.raises(ValueError, match="is the shared catalogue an eessi source marks"):
            _settings(source, name="EESSI mirror", version="2023.06")

    def test_cluster_catalogue_cannot_take_an_upstream_name(self):
        with pytest.raises(ValueError, match="loads from upstream"):
            _settings(name="eessi")

    def test_availability_needs_the_eessi_version(self):
        with pytest.raises(ValueError, match="eessi_version"):
            EessiSource(type="eessi", metadata=EESSI_METADATA)

    def test_no_matching_build_fails_the_collection(self):
        source = {
            "type": "eessi",
            "metadata": EESSI_METADATA,
            "eessi_version": "2023.06",
            "cpu_arch": "x86_64/typo",
        }

        with pytest.raises(BackendError, match="eessi software source found nothing"):
            software_catalog.collect(_settings(source))

    def test_owned_mode_publishes_the_software(self):
        source = {
            "type": "eessi",
            "metadata": EESSI_METADATA,
            "mode": "owned",
            "eessi_version": "2023.06",
        }

        report = software_catalog.collect(_settings(source))

        assert report.shared_availability == []
        gromacs, site_tool = report.catalog["packages"]
        assert site_tool["name"] == "SiteTool"
        assert [v["module_version"] for v in gromacs["versions"]] == [
            "2024.1-foss-2023b",
            "2024.1-foss-2023b-CUDA-12.1.1",
        ]
        assert gromacs["versions"][0]["version"] == "2024.1"
        assert gromacs["versions"][0]["targets"] == [
            {
                "target_type": "cpu_architecture",
                "target_name": "x86_64",
                "target_subtype": "amd/zen3",
                "metadata": {"full_arch": "x86_64/amd/zen3"},
            },
            {
                "target_type": "cpu_architecture",
                "target_name": "aarch64",
                "target_subtype": "neoverse_v1",
                "metadata": {"full_arch": "aarch64/neoverse_v1"},
            },
        ]
        assert _availability(report)[0] == {
            "package": "GROMACS",
            "version": "2024.1-foss-2023b",
            "installed": True,
        }

    def test_follows_a_redirect_of_the_metadata_url(self):
        url = "http://eessi.example.org/metadata.json"
        moved = "https://eessi.example.org/metadata.json"
        with respx.mock() as router:
            router.get(url).respond(301, headers={"Location": moved})
            router.get(moved).respond(200, text=Path(EESSI_METADATA).read_text())
            shared = software_catalog.eessi_availability(
                EessiSource(type="eessi", metadata=url, eessi_version="2023.06")
            )

        assert len(shared.items) == 3

    def test_reads_metadata_from_a_url(self):
        url = "https://eessi.example.org/api_data/eessi_api_metadata_software.json"
        with respx.mock() as router:
            router.get(url).respond(200, text=Path(EESSI_METADATA).read_text())
            shared = software_catalog.eessi_availability(
                EessiSource(type="eessi", metadata=url, eessi_version="2023.06")
            )

        assert len(shared.items) == 3

    def test_unreadable_metadata_fails_the_collection(self, tmp_path):
        url = "https://eessi.example.org/missing.json"
        with respx.mock() as router:
            router.get(url).mock(return_value=httpx.Response(404))
            with pytest.raises(BackendError, match="Cannot read EESSI metadata"):
                software_catalog.eessi_availability(
                    EessiSource(type="eessi", metadata=url, eessi_version="2023.06")
                )
        with pytest.raises(BackendError, match="Cannot read EESSI metadata"):
            software_catalog.eessi_availability(
                EessiSource(
                    type="eessi", metadata=str(tmp_path / "missing.json"), eessi_version="2023.06"
                )
            )


class TestCollect:
    def test_requestable_entries_are_not_installed(self):
        settings = _settings(
            {"type": "eessi", "metadata": EESSI_METADATA, "eessi_version": "2023.06"},
            requestable=[{"package": "CP2K", "version": "2025.1"}],
        )

        report = software_catalog.collect(settings)

        assert report.catalog["packages"] == [
            {
                "name": "CP2K",
                "description": "",
                "homepage": "",
                "categories": [],
                "versions": [
                    {
                        "version": "2025.1",
                        "module_version": "",
                        "metadata": {},
                        "targets": [],
                        "installed": False,
                    }
                ],
            }
        ]
        assert _availability(report) == [
            {"package": "CP2K", "version": "2025.1", "installed": False}
        ]
        assert len(report.shared_availability) == 1

    def test_requestable_version_of_an_installed_build_is_dropped(self):
        settings = _settings(
            {
                "type": "eessi",
                "metadata": EESSI_METADATA,
                "mode": "owned",
                "eessi_version": "2023.06",
            },
            requestable=[
                {"package": "GROMACS", "version": "2024.1"},
                {"package": "GROMACS", "version": "2025.1"},
            ],
        )

        report = software_catalog.collect(settings)

        assert _versions(report)["GROMACS"] == [
            "2024.1-foss-2023b",
            "2024.1-foss-2023b-CUDA-12.1.1",
            "2025.1",
        ]
        assert [item for item in _availability(report) if item["package"] == "GROMACS"] == [
            {"package": "GROMACS", "version": "2024.1-foss-2023b", "installed": True},
            {"package": "GROMACS", "version": "2024.1-foss-2023b-CUDA-12.1.1", "installed": True},
            {"package": "GROMACS", "version": "2025.1", "installed": False},
        ]

    def test_sources_merge_into_one_owned_catalogue(self, tmp_path):
        (tmp_path / "GROMACS_2024.1.sif").touch()
        settings = _settings(
            {"type": "lmod_spider", "modulepath": MODULEPATH},
            {"type": "containers", "paths": [str(tmp_path)]},
        )

        with _spider_returns(SPIDER):
            report = software_catalog.collect(settings)

        assert _versions(report)["GROMACS"] == [
            "2024.1-foss-2023b",
            "2023.3-foss-2023a",
            "2024.1",
        ]

    def test_unknown_source_type_is_rejected(self):
        with pytest.raises(ValueError, match="lmod_spider"):
            _settings({"type": "spack"})


class TestSlurmBackend:
    def test_without_a_section_collects_nothing(self):
        backend = SlurmBackend(dict(BACKEND_SETTINGS), {})

        assert backend.get_software_catalog() is None

    def test_collects_the_configured_sources(self):
        backend = SlurmBackend(
            {
                **BACKEND_SETTINGS,
                "software_catalog": {
                    "sources": [
                        {"type": "eessi", "metadata": EESSI_METADATA, "eessi_version": "2023.06"}
                    ]
                },
            },
            {},
        )

        report = backend.get_software_catalog()

        assert report.catalog is None
        assert len(report.shared_availability[0].items) == 3

    def test_settings_schema_declares_the_section(self):
        schema = SlurmBackendSettingsSchema(
            **BACKEND_SETTINGS,
            software_catalog={
                "name": "Cluster A software",
                "interval_hours": 12,
                "sources": [{"type": "lmod_spider", "modulepath": ["/apps/modules/all"]}],
            },
        )

        assert isinstance(schema.software_catalog.sources[0], LmodSpiderSource)
        with pytest.raises(ValueError, match="unknown_key"):
            SlurmBackendSettingsSchema(**BACKEND_SETTINGS, software_catalog={"unknown_key": True})
