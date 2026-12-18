"""Collecting the software a SLURM cluster offers.

Each entry of ``backend_settings.software_catalog.sources`` names a collector:

- ``lmod_spider``: the environment modules Lmod's ``spider -o spider-json``
  finds on ``modulepath``; one package per module name, one version per module
  version, with description, URL and category.
- ``containers``: container images, as ``*.sif`` files under ``paths`` and OCI
  references in ``images``; one package per image name, one version per tag.
- ``eessi``: a local EESSI repository's EESSI-API metadata. In ``owned`` mode
  its software joins the cluster's catalogue; in ``availability`` mode it marks the
  locally present versions of the linked shared EESSI catalogue installed.

Everything collected is installed. ``requestable`` entries are added to the
cluster's catalogue as not installed. A source that fails, or finds nothing, fails
the whole collection: published with ``sync``, a partial catalogue would
replace a complete one, and an empty availability list would mark every
version not installed.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import httpx

from waldur_site_agent.backend import logger
from waldur_site_agent.backend.exceptions import BackendError
from waldur_site_agent.backend.software_catalog import (
    SharedCatalogAvailability,
    SoftwareCatalogBuilder,
    SoftwareCatalogReport,
)
from waldur_site_agent.common.healthz import touch_heartbeat
from waldur_site_agent_slurm.schemas import (
    ContainersSource,
    EessiSource,
    LmodSpiderSource,
    SlurmSoftwareCatalogSettings,
)

EESSI_METADATA_TIMEOUT_SECONDS = 60
# How often a long-running spider touches the liveness heartbeat.
HEARTBEAT_INTERVAL_SECONDS = 30

# An EasyBuild module version: <release>-<toolchain>-<toolchain version>[-<suffix>].
# Toolchain names may hold hyphens (intel-compilers), each part starting with a letter.
_EASYBUILD_VERSION = re.compile(
    r"^(?P<release>[^-]+)-[A-Za-z]\w*(?:-[A-Za-z]\w*)*-\d[\w.]*(?:-.+)?$"
)

# The tag part of an image file named <name>_<tag>.sif, as `apptainer pull` names them.
_SIF_TAG = re.compile(r"^(latest|v?\d[\w.+-]*)$")


def collect(settings: SlurmSoftwareCatalogSettings) -> SoftwareCatalogReport:
    """Collect from every configured source."""
    builder = SoftwareCatalogBuilder()
    shared: list[SharedCatalogAvailability] = []
    for source in settings.sources:
        if isinstance(source, LmodSpiderSource):
            found = collect_lmod_spider(source, builder)
        elif isinstance(source, ContainersSource):
            found = collect_containers(source, builder)
        elif source.mode == "owned":
            found = collect_eessi(source, builder)
        else:
            availability = eessi_availability(source)
            found = len(availability.items)
            shared.append(availability)
        if not found:
            # Most likely an unmounted or misconfigured path: publishing would
            # wipe what the source contributed before.
            msg = (
                f"The {source.type} software source found nothing; not publishing. "
                "Remove a source that is empty on purpose."
            )
            raise BackendError(msg)
    builder.add_requestable(settings.requestable)
    report = builder.build(settings, shared)
    logger.info(
        "Collected %d software packages and %d shared catalogue availability lists",
        len(builder),
        len(report.shared_availability),
    )
    return report


# Lmod


def run_spider(source: LmodSpiderSource) -> dict[str, Any]:
    """Run Lmod's spider on the module path and return its JSON output."""
    command = source.spider_command
    if not command:
        lmod_dir = os.environ.get("LMOD_DIR")
        command = str(Path(lmod_dir) / "spider") if lmod_dir else "spider"
    # An unmounted file system leaves an empty mount point behind.
    missing = [path for path in source.modulepath if not _has_entries(Path(path))]
    if missing:
        msg = f"Module directories are missing or empty: {', '.join(missing)}"
        raise BackendError(msg)
    args = [command, "-o", "spider-json", ":".join(source.modulepath)]
    try:
        stdout = run_with_heartbeat(args, source.timeout_seconds)
    except FileNotFoundError as e:
        msg = f"Lmod spider not found: {e}"
        raise BackendError(msg) from e
    except subprocess.CalledProcessError as e:
        msg = f"Lmod spider failed with exit code {e.returncode}: {e.stderr}"
        raise BackendError(msg) from e
    except subprocess.TimeoutExpired as e:
        msg = f"Lmod spider did not finish within {source.timeout_seconds} seconds"
        raise BackendError(msg) from e
    try:
        return json.loads(stdout)
    except json.JSONDecodeError as e:
        msg = f"Lmod spider printed invalid JSON: {e}"
        raise BackendError(msg) from e


def _has_entries(directory: Path) -> bool:
    return directory.is_dir() and any(directory.iterdir())


def run_with_heartbeat(args: list[str], timeout_seconds: float) -> str:
    """Run a command and return its stdout, touching the heartbeat while it runs.

    A large module tree can take spider longer than the liveness probe allows
    between heartbeats. Raises like ``subprocess.run(check=True, timeout=…)``.
    """
    logger.debug("Executing command: %s", " ".join(args))
    deadline = time.monotonic() + timeout_seconds
    with subprocess.Popen(
        args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, encoding="utf-8", errors="replace"
    ) as process:
        while True:
            touch_heartbeat()
            remaining = deadline - time.monotonic()
            try:
                stdout, stderr = process.communicate(
                    timeout=max(min(HEARTBEAT_INTERVAL_SECONDS, remaining), 0.01)
                )
                break
            except subprocess.TimeoutExpired:
                if time.monotonic() >= deadline:
                    process.kill()
                    process.communicate()
                    raise
    if process.returncode:
        raise subprocess.CalledProcessError(process.returncode, args, stdout, stderr)
    return stdout


def _text(value: Any) -> str:  # noqa: ANN401
    """A string field of spider output, or empty when it is anything else."""
    return value if isinstance(value, str) else ""


def _whatis(lines: Any) -> dict[str, str]:  # noqa: ANN401
    """``whatis`` lines such as ``Homepage: https://…``, keyed by lowercase label."""
    fields: dict[str, str] = {}
    if not isinstance(lines, list):
        return fields
    for line in lines:
        if not isinstance(line, str):
            continue
        label, separator, value = line.partition(":")
        if separator and value.strip():
            fields.setdefault(label.strip().lower(), value.strip())
    return fields


def lmod_modules(spider: dict[str, Any], include_hidden: bool = False) -> Iterator[dict[str, Any]]:
    """Modules of spider-json output: ``{name: {modulefile: {fullName, Version, …}}}``."""
    for name, modulefiles in spider.items():
        if not isinstance(modulefiles, dict):
            continue
        for entry in modulefiles.values():
            if not isinstance(entry, dict):
                continue
            if entry.get("hidden") and not include_hidden:
                continue
            # The module name is what `module load` takes. Spider's Version can
            # be a whatis("Version: …") line instead, shared by several builds.
            full_name = _text(entry.get("fullName"))
            if full_name.startswith(f"{name}/"):
                version = full_name[len(name) + 1 :]
            else:
                version = "" if full_name else _text(entry.get("Version"))
            whatis = _whatis(entry.get("whatis"))
            category = _text(entry.get("Category")) or whatis.get("category") or ""
            yield {
                "package": name,
                "version": version,
                "description": _text(entry.get("Description")) or whatis.get("description") or "",
                "homepage": (
                    _text(entry.get("URL")) or whatis.get("homepage") or whatis.get("url") or ""
                ),
                "categories": [part.strip() for part in category.split(",") if part.strip()],
            }


def release_version(module_version: str) -> str:
    """The release a module version builds, such as ``2024.1`` of ``2024.1-foss-2023b``.

    Recognises EasyBuild names (release, toolchain, toolchain version and an
    optional suffix); any other module version is its own release.
    """
    match = _EASYBUILD_VERSION.match(module_version)
    return match.group("release") if match else module_version


def collect_lmod_spider(source: LmodSpiderSource, builder: SoftwareCatalogBuilder) -> int:
    """Add the modules spider finds.

    The module version is kept as is; the version is its release, so builds of
    one release group together and a requestable release is recognised as
    installed.

    Returns the number of modules found.
    """
    found = 0
    unversioned = []
    for module in lmod_modules(run_spider(source), source.include_hidden):
        found += 1
        if not module["version"]:
            # Waldur needs a version; a bare modulefile such as matlab.lua has none.
            unversioned.append(module["package"])
            continue
        builder.add_version(
            module["package"],
            release_version(module["version"]),
            module_version=module["version"],
            description=module["description"],
            homepage=module["homepage"],
            categories=module["categories"],
        )
    if unversioned:
        logger.warning(
            "Skipping %d modules without a version: %s",
            len(unversioned),
            ", ".join(sorted(unversioned)),
        )
    return found


# Containers


def parse_sif_name(stem: str) -> tuple[str, str]:
    """Image name and tag of a file named ``<name>_<tag>.sif``.

    A file without a recognisable tag is the ``latest`` version of its name.
    """
    name, separator, tag = stem.rpartition("_")
    if separator and name and _SIF_TAG.match(tag):
        return name, tag
    return stem, "latest"


def parse_image_reference(reference: str) -> tuple[str, str]:
    """Image name and tag of an OCI reference such as ``docker://ghcr.io/org/tool:1.2``.

    Without a tag, the version is the digest if there is one, else ``latest``.
    """
    without_scheme = reference.split("://", 1)[-1]
    repository, _, digest = without_scheme.partition("@")
    last = repository.rsplit("/", 1)[-1]
    name, separator, tag = last.partition(":")
    if separator and tag:
        return name, tag
    return name, digest or "latest"


def collect_containers(source: ContainersSource, builder: SoftwareCatalogBuilder) -> int:
    """Add image files under the paths and the listed OCI references.

    Returns the number of images found.
    """
    found = 0
    for directory in source.paths:
        root = Path(directory)
        if not root.is_dir():
            msg = f"Container image directory {directory} does not exist"
            raise BackendError(msg)
        # The extension the pattern fixes, such as .sif, is not part of the tag.
        suffix = Path(source.pattern).suffix
        if any(char in suffix for char in "*?["):
            suffix = ""
        files = root.rglob(source.pattern) if source.recursive else root.glob(source.pattern)
        found_here = 0
        for path in sorted(files):
            if not path.is_file():
                continue
            found_here += 1
            stem = path.name[: -len(suffix)] if suffix and path.name.endswith(suffix) else path.name
            name, tag = parse_sif_name(stem)
            builder.add_version(
                name,
                tag,
                targets=[
                    {
                        "target_type": "container",
                        "target_name": "apptainer",
                        "location": str(path),
                    }
                ],
            )
        if not found_here:
            # Most likely an unmounted file system; publishing would drop its images.
            msg = f"No container images match {source.pattern} in {directory}"
            raise BackendError(msg)
        found += found_here
    for reference in source.images:
        found += 1
        name, tag = parse_image_reference(reference)
        builder.add_version(
            name,
            tag,
            targets=[{"target_type": "container", "target_name": "oci", "location": reference}],
        )
    return found


# EESSI


def load_eessi_metadata(location: str) -> dict[str, Any]:
    """Read EESSI-API metadata JSON from a path or an http(s) URL."""
    try:
        if location.startswith(("http://", "https://")):
            response = httpx.get(
                location, timeout=EESSI_METADATA_TIMEOUT_SECONDS, follow_redirects=True
            )
            response.raise_for_status()
            return response.json()
        return json.loads(Path(location).read_text(encoding="utf-8"))
    except (OSError, httpx.HTTPError, ValueError) as e:
        msg = f"Cannot read EESSI metadata from {location}: {e}"
        raise BackendError(msg) from e


def _eessi_version(version: dict[str, Any]) -> str | None:
    """The EESSI version a build belongs to, from its first required module."""
    required = version.get("required_modules") or []
    if not required:
        return None
    first = required[0]
    if isinstance(first, str) and first.startswith("EESSI/"):
        return first.split("/", 1)[1]
    if isinstance(first, dict) and first.get("module_name") == "EESSI":
        return first.get("module_version")
    return None


def eessi_versions(
    metadata: dict[str, Any], source: EessiSource
) -> Iterator[tuple[str, dict[str, Any], dict[str, Any]]]:
    """(package name, package, version) of every build the source selects."""
    software = metadata.get("software") or {}
    for name, package in software.items():
        if not isinstance(package, dict):
            continue
        for version in package.get("versions") or []:
            if not isinstance(version, dict) or not version.get("version"):
                continue
            if source.eessi_version and _eessi_version(version) != source.eessi_version:
                continue
            if source.cpu_arch and source.cpu_arch not in (version.get("cpu_arch") or []):
                continue
            yield name, package, version


def _module_version(version: dict[str, Any]) -> str:
    module = version.get("module")
    return (module.get("module_version") or "") if isinstance(module, dict) else ""


def collect_eessi(source: EessiSource, builder: SoftwareCatalogBuilder) -> int:
    """Add the repository's software to the cluster's catalogue.

    Returns the number of builds found.
    """
    found = 0
    for name, package, version in eessi_versions(load_eessi_metadata(source.metadata), source):
        found += 1
        architectures = version.get("cpu_arch") or []
        if source.cpu_arch:
            architectures = [source.cpu_arch]
        targets = []
        for architecture in architectures:
            family, _, microarchitecture = architecture.partition("/")
            targets.append(
                {
                    "target_type": "cpu_architecture",
                    "target_name": family,
                    "target_subtype": microarchitecture or "generic",
                    "metadata": {"full_arch": architecture},
                }
            )
        builder.add_version(
            name,
            version["version"],
            module_version=_module_version(version),
            description=package.get("description") or "",
            homepage=package.get("homepage") or "",
            categories=package.get("categories") or [],
            targets=targets,
        )
    return found


def eessi_availability(source: EessiSource) -> SharedCatalogAvailability:
    """The repository's builds, as installed versions of the linked EESSI catalogue."""
    items = []
    seen = set()
    for name, _, version in eessi_versions(load_eessi_metadata(source.metadata), source):
        key = (name, _module_version(version) or version["version"])
        if key in seen:
            continue
        seen.add(key)
        items.append({"package": key[0], "version": key[1], "installed": True})
    return SharedCatalogAvailability(
        catalog_name=source.catalog_name,
        catalog_version=source.eessi_version,
        items=items,
    )
