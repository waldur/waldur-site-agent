"""The software a backend offers, as reported to Waldur's software catalogue.

A backend that knows which software it provides overrides
``BaseBackend.get_software_catalog`` and returns a ``SoftwareCatalogReport``:

- ``catalog``: the cluster's own catalogue, in the payload shape of Waldur's
  ``push_catalog`` (packages → versions → targets), each version carrying
  whether it is installed;
- ``shared_availability``: the versions of other catalogues linked to the
  offering (such as EESSI) that are installed locally.

``SoftwareCatalogBuilder`` assembles the cluster's catalogue from any number of
sources and adds the configured ``requestable`` entries as not installed. The
report is published by ``waldur_site_agent.common.software_catalog``.

Settings live in ``backend_settings.software_catalog``; without that section
nothing is collected or sent.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from waldur_site_agent.backend import logger
from waldur_site_agent.common.plugin_schemas import SECRET

SETTINGS_KEY = "software_catalog"

# Field limits of Waldur's push serializer. An entry beyond them would reject
# the whole push, so it is left out instead.
MAX_PACKAGE_NAME_LENGTH = 200
MAX_VERSION_LENGTH = 100
MAX_MODULE_VERSION_LENGTH = 150
MAX_HOMEPAGE_LENGTH = 200
MAX_TARGET_TYPE_LENGTH = 50
MAX_TARGET_NAME_LENGTH = 100
MAX_TARGET_SUBTYPE_LENGTH = 50
MAX_TARGET_LOCATION_LENGTH = 500

# Names of the catalogues Waldur loads from upstream sources (mastermind's
# software_catalog.tasks.NAME_TO_CATALOG_TYPE). Waldur refuses a push under one
# of them in any case, so the agent refuses the setting instead of failing
# every push.
UPSTREAM_CATALOG_NAMES = ("EESSI", "Spack")


class RequestableEntry(BaseModel):
    """Software that is known but not installed, offered for request."""

    model_config = ConfigDict(extra="forbid")

    package: str = Field(..., description="Package name")
    version: str = Field(..., description="Version that can be requested")
    description: str = Field(default="", description="Package description")
    homepage: str = Field(default="", description="Package homepage URL")


class SoftwareCatalogSettings(BaseModel):
    """The ``software_catalog`` section of ``backend_settings``.

    Backends add their own fields, such as the sources to collect from.
    """

    # The section may hold a token: keep it out of validation errors.
    model_config = ConfigDict(extra="allow", hide_input_in_errors=True)

    interval_hours: float = Field(
        default=24, gt=0, description="Hours between two collections in report mode"
    )
    waldur_api_token: str = Field(
        default="",
        description=(
            "Token used only to push the cluster's catalogue. Waldur accepts the "
            "push from staff, or from a user holding SOFTWARE_CATALOG.PUSH on the "
            "offering, its organization or its service provider (offering "
            "managers and organization owners hold it by default). Empty means "
            "the offering's own token."
        ),
        json_schema_extra=SECRET,
    )
    name: str = Field(
        default="",
        max_length=100,
        description=(
            "Name of the cluster's catalogue. Waldur keeps a pushed catalogue per "
            "organization, so the name, with version and type, must be unique among "
            "the offerings of one organization: two of its offerings that use one "
            "name share a catalogue, and each push with sync replaces what the other "
            "pushed. Another organization's catalogue of the same name is separate. "
            "The names of upstream catalogues (EESSI, Spack) cannot be used."
        ),
    )
    version: str = Field(default="current", max_length=50, description="Catalogue version")
    catalog_type: Literal["binary_runtime", "source_package", "package_manager"] = Field(
        default="binary_runtime", description="Catalogue type"
    )
    description: str = Field(default="", description="Catalogue description")
    requestable: list[RequestableEntry] = Field(
        default_factory=list,
        description="Software added to the cluster's catalogue as not installed",
    )

    @field_validator("name")
    @classmethod
    def validate_name_is_not_upstream(cls, name: str) -> str:
        """Refuse the name of a catalogue Waldur loads from upstream."""
        reserved = {upstream.casefold() for upstream in UPSTREAM_CATALOG_NAMES}
        if name.strip().casefold() in reserved:
            msg = (
                f"software_catalog.name {name} is the name of a catalogue Waldur loads "
                f"from upstream ({', '.join(UPSTREAM_CATALOG_NAMES)}), which cannot be "
                "pushed; give the cluster's catalogue its own name"
            )
            raise ValueError(msg)
        # Waldur trims the name on save; trimmed here too, the lookup of the
        # previous push matches it.
        return name.strip()


def get_settings(backend_settings: dict[str, Any]) -> SoftwareCatalogSettings | None:
    """Parse the ``software_catalog`` section, or return None when there is none."""
    section = backend_settings.get(SETTINGS_KEY)
    if not section:
        return None
    return SoftwareCatalogSettings.model_validate(section)


@dataclass
class SharedCatalogAvailability:
    """Which versions of a shared catalogue linked to the offering are installed.

    The link is found by catalogue name, and by version when several versions
    of the catalogue are linked. Items name a version as
    ``{"package", "version", "installed"}``.
    """

    catalog_name: str
    items: list[dict[str, Any]]
    catalog_version: str | None = None


@dataclass
class SoftwareCatalogReport:
    """What a backend reports about its software in one collection."""

    # push_catalog payload without ``sync`` and the offering; each version
    # carries ``installed``. None when the backend collected no software.
    catalog: dict[str, Any] | None = None
    shared_availability: list[SharedCatalogAvailability] = field(default_factory=list)


def _homepage(url: str) -> str:
    """The URL stripped, or empty when it cannot fit Waldur's homepage field.

    Waldur blanks a homepage it does not accept as a URL rather than rejecting
    the push, so only the length is checked here.
    """
    url = (url or "").strip()
    return "" if len(url) > MAX_HOMEPAGE_LENGTH else url


def _target_fits(target: dict[str, Any]) -> bool:
    return (
        0 < len(target.get("target_type", "")) <= MAX_TARGET_TYPE_LENGTH
        and 0 < len(target.get("target_name", "")) <= MAX_TARGET_NAME_LENGTH
        and len(target.get("target_subtype", "")) <= MAX_TARGET_SUBTYPE_LENGTH
        and len(target.get("location", "")) <= MAX_TARGET_LOCATION_LENGTH
    )


class SoftwareCatalogBuilder:
    """Collects packages from several sources into the cluster's catalogue.

    Packages are merged by name and versions by their key, which is the module
    version or, without one, the version, as Waldur keys them. The first source
    to add a package or version wins; later ones only fill in an empty
    description, homepage or category list, and add targets the version does not
    have yet, so one build found in two places carries both.
    """

    def __init__(self) -> None:
        """Start an empty catalogue."""
        self._packages: dict[str, dict[str, Any]] = {}
        self._installed: dict[tuple[str, str], bool] = {}
        self._targets: dict[tuple[str, str], dict[tuple[str, str, str], dict[str, Any]]] = {}

    def __len__(self) -> int:
        """Number of packages collected so far."""
        return len(self._packages)

    def add_version(
        self,
        package: str,
        version: str,
        *,
        module_version: str = "",
        installed: bool = True,
        description: str = "",
        homepage: str = "",
        categories: list[str] | None = None,
        targets: list[dict[str, Any]] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        """Add one version of a package. Entries Waldur would reject are skipped."""
        package = package.strip()
        version = version.strip()
        module_version = module_version.strip()
        if not package or not version:
            logger.debug("Skipping software without a name or version: %r %r", package, version)
            return
        if (
            len(package) > MAX_PACKAGE_NAME_LENGTH
            or len(version) > MAX_VERSION_LENGTH
            or len(module_version) > MAX_MODULE_VERSION_LENGTH
        ):
            logger.warning(
                "Skipping software %s %s: name or version is too long for Waldur",
                package,
                version,
            )
            return

        entry = self._packages.get(package)
        if entry is None:
            entry = {
                "name": package,
                "description": "",
                "homepage": "",
                "categories": [],
                "versions": [],
            }
            self._packages[package] = entry
        entry["description"] = entry["description"] or (description or "").strip()
        entry["homepage"] = entry["homepage"] or _homepage(homepage)
        entry["categories"] = entry["categories"] or [
            category.strip()
            for category in categories or []
            if isinstance(category, str) and category.strip()
        ]

        key = (package, module_version or version)
        if key in self._installed:
            # A version found installed stays installed, whichever source came first.
            self._installed[key] = self._installed[key] or installed
        else:
            self._installed[key] = installed
            self._targets[key] = {}
            entry["versions"].append(
                {
                    "version": version,
                    "module_version": module_version,
                    "metadata": metadata or {},
                    # Both set when the report is built.
                    "targets": [],
                    "installed": installed,
                }
            )

        unique_targets = self._targets[key]
        for target in targets or []:
            if not _target_fits(target):
                logger.debug("Skipping target of %s %s: %s", package, version, target)
                continue
            target_key = (
                target["target_type"],
                target["target_name"],
                target.get("target_subtype", ""),
            )
            unique_targets.setdefault(target_key, target)

    def add_requestable(self, entries: list[RequestableEntry]) -> None:
        """Add known but not installed software.

        An entry whose version an installed build of the package already has,
        as its version or module version, is dropped when the report is built.
        """
        for entry in entries:
            self.add_version(
                entry.package,
                entry.version,
                installed=False,
                description=entry.description,
                homepage=entry.homepage,
            )

    def _drop_requestable_installed_elsewhere(self) -> None:
        """Drop not-installed versions an installed build of the package shadows.

        Waldur would record both, so the offering would list ``GROMACS 2024.1``
        as requestable next to the installed build ``2024.1-foss-2023b`` of the
        same release.
        """
        for name, entry in self._packages.items():
            installed = set()
            for version in entry["versions"]:
                if self._installed[(name, version["module_version"] or version["version"])]:
                    installed.update({version["version"], version["module_version"]})
            kept = []
            for version in entry["versions"]:
                key = version["module_version"] or version["version"]
                if not self._installed[(name, key)] and version["version"] in installed:
                    logger.debug("Requestable %s %s is installed; skipping it", name, key)
                    del self._installed[(name, key)]
                    del self._targets[(name, key)]
                    continue
                kept.append(version)
            entry["versions"] = kept
        for name in [name for name, entry in self._packages.items() if not entry["versions"]]:
            del self._packages[name]

    def build(
        self,
        settings: SoftwareCatalogSettings,
        shared_availability: list[SharedCatalogAvailability] | None = None,
    ) -> SoftwareCatalogReport:
        """Return the report: the cluster's catalogue, if any packages were collected."""
        report = SoftwareCatalogReport(
            shared_availability=merge_shared_availability(shared_availability or [])
        )
        self._drop_requestable_installed_elsewhere()
        if not self._packages:
            return report
        if not settings.name:
            msg = (
                "software_catalog.name is required to publish the cluster's catalogue; "
                "it must be unique among the offerings of one organization"
            )
            raise ValueError(msg)
        for name, entry in self._packages.items():
            for version in entry["versions"]:
                key = (name, version["module_version"] or version["version"])
                version["installed"] = self._installed[key]
                version["targets"] = list(self._targets[key].values())
        report.catalog = {
            "name": settings.name,
            "version": settings.version,
            "catalog_type": settings.catalog_type,
            "description": settings.description,
            "packages": list(self._packages.values()),
        }
        return report


def merge_shared_availability(
    shared_availability: list[SharedCatalogAvailability],
) -> list[SharedCatalogAvailability]:
    """One availability list per linked catalogue, merging lists that name the same one.

    Each list is sent with ``sync``, so a second list for the same catalogue,
    such as from a second CPU target, would mark the first one's versions not
    installed. An item installed in any of the lists is installed.
    """
    merged: dict[tuple[str, str | None], SharedCatalogAvailability] = {}
    items: dict[tuple[str, str | None], dict[tuple[Any, Any], dict[str, Any]]] = {}
    for shared in shared_availability:
        catalog_key = (shared.catalog_name, shared.catalog_version)
        if catalog_key not in merged:
            merged[catalog_key] = SharedCatalogAvailability(
                catalog_name=shared.catalog_name,
                catalog_version=shared.catalog_version,
                items=[],
            )
            items[catalog_key] = {}
        seen = items[catalog_key]
        for item in shared.items:
            item_key = (item.get("package"), item.get("version"))
            if item_key in seen:
                seen[item_key]["installed"] = seen[item_key]["installed"] or item["installed"]
                continue
            seen[item_key] = dict(item)
            merged[catalog_key].items.append(seen[item_key])
    return list(merged.values())
