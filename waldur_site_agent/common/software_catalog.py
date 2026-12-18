"""Publishing a backend's software catalogue to Waldur.

``report`` mode calls ``collect_and_publish`` once per offering and cycle. It
does nothing unless ``backend_settings`` has a ``software_catalog`` section, and
collects at most once per ``software_catalog.interval_hours`` (24 by default).
The first cycle after the agent starts always collects.

Publishing a ``SoftwareCatalogReport``:

1. The cluster's catalogue goes to ``push_catalog`` with ``sync``, so software
   gone from the cluster is removed from it, together with the offering and
   ``tracks_installation``. Waldur links the catalogue to the offering and, in
   the same transaction as the load, records which pushed versions are
   installed: collected software is, ``requestable`` entries are not. The push
   needs staff, or ``SOFTWARE_CATALOG.PUSH`` on the offering (offering
   managers and organization owners hold it by default), so it uses
   ``software_catalog.waldur_api_token`` when set.
2. Each shared catalogue's availability goes to its link on the offering,
   found by catalogue name and, if given, version, with ``sync`` and
   ``tracks_installation`` in the same call.

Each step is best effort: a failure is logged and the remaining steps still run.
Nothing here raises into the report cycle.

``waldur_site_agent_software_catalog`` runs the same collection on demand;
``--dry-run`` prints what would be sent, as JSON on stdout, without calling
Waldur. The command logs to stderr.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import uuid as uuid_lib
from typing import Any

import httpx
from waldur_api_client import AuthenticatedClient

from waldur_site_agent.backend import logger
from waldur_site_agent.backend.backends import BaseBackend
from waldur_site_agent.backend.software_catalog import (
    SharedCatalogAvailability,
    SoftwareCatalogReport,
    SoftwareCatalogSettings,
    get_settings,
)
from waldur_site_agent.common import structures, utils
from waldur_site_agent.common.healthz import HEARTBEAT_PATH_ENV

PUSH_PATH = "/api/marketplace-software-catalogs/push_catalog/"
UNMATCHED_EXAMPLES = 5
MAX_LOGGED_RESPONSE_LENGTH = 2000

# Offering UUID -> monotonic time of its last collection, for this process.
_last_collection: dict[str, float] = {}


class SoftwareCatalogPublishError(Exception):
    """A step of publishing the catalogue failed."""


def is_due(offering_uuid: str, interval_hours: float) -> bool:
    """Whether the offering's catalogue is due for collection."""
    last = _last_collection.get(offering_uuid)
    return last is None or time.monotonic() - last >= interval_hours * 3600


def record_collection(offering_uuid: str) -> None:
    """Remember that the offering's catalogue was collected now."""
    _last_collection[offering_uuid] = time.monotonic()


def _same_uuid(first: str | None, second: str | None) -> bool:
    if not first or not second:
        return False
    try:
        return uuid_lib.UUID(str(first)).hex == uuid_lib.UUID(str(second)).hex
    except ValueError:
        return str(first) == str(second)


class SoftwareCatalogPublisher:
    """Sends a ``SoftwareCatalogReport`` to the offering in Waldur."""

    def __init__(
        self,
        client: AuthenticatedClient,
        offering_uuid: str,
        push_client: AuthenticatedClient | None = None,
    ) -> None:
        """Bind the publisher to an offering.

        ``push_client`` authenticates the catalogue push; without it
        ``client`` is used.
        """
        self.client = client
        self.push_client = push_client or client
        self.offering_uuid = offering_uuid
        self._offering_path = f"/api/marketplace-provider-offerings/{offering_uuid}/"

    @staticmethod
    def _request(
        client: AuthenticatedClient,
        method: str,
        path: str,
        **kwargs: Any,  # noqa: ANN401
    ) -> Any:  # noqa: ANN401
        try:
            response = client.get_httpx_client().request(method, path, **kwargs)
        except httpx.HTTPError as e:
            msg = f"{method} {path} failed: {e}"
            raise SoftwareCatalogPublishError(msg) from e
        if response.is_error:
            # A validation error repeats per entry: bound it for a large catalogue.
            body = response.text[:MAX_LOGGED_RESPONSE_LENGTH]
            msg = f"{method} {path} rejected (HTTP {response.status_code}): {body}"
            raise SoftwareCatalogPublishError(msg)
        try:
            return response.json()
        except ValueError as e:
            msg = f"{method} {path} returned no JSON: {response.text[:200]}"
            raise SoftwareCatalogPublishError(msg) from e

    def publish(self, report: SoftwareCatalogReport) -> bool:
        """Publish every part of the report. Failures are logged, not raised.

        Returns whether every part was published.
        """
        published = True
        pushed_uuid: str | None = None
        if report.catalog is not None:
            try:
                pushed_uuid = self._push_catalog(report.catalog)
            except SoftwareCatalogPublishError as e:
                published = False
                logger.warning("Software catalogue push failed: %s", e)

        if not report.shared_availability:
            return published
        try:
            offering = self._request(
                self.client, "GET", self._offering_path, params={"field": ["software_catalogs"]}
            )
        except SoftwareCatalogPublishError as e:
            logger.warning("Cannot record installed versions of shared catalogues: %s", e)
            return False
        links = offering.get("software_catalogs") or []
        for shared in report.shared_availability:
            try:
                link = self._find_shared_link(links, shared, pushed_uuid)
                self._set_availability(link, shared.items)
            except SoftwareCatalogPublishError as e:
                published = False
                logger.warning(
                    "Recording installed versions of catalogue %s failed: %s",
                    shared.catalog_name,
                    e,
                )
        return published

    def _push_catalog(self, catalog: dict[str, Any]) -> str:
        """Push the cluster's catalogue; return its UUID.

        Waldur loads it in a background task; its outcome is in the catalogue's
        ``update_errors`` and is logged by the next push.
        """
        previous = self._find_previous_push(catalog)
        if previous and previous.get("update_errors"):
            logger.warning(
                "Waldur failed to load the previous push of software catalogue %s: %s",
                catalog["name"],
                previous["update_errors"],
            )
        version_count = sum(len(package["versions"]) for package in catalog["packages"])
        logger.info(
            "Pushing software catalogue %s %s: %d packages, %d versions",
            catalog["name"],
            catalog["version"],
            len(catalog["packages"]),
            version_count,
        )
        response = self._request(
            self.push_client,
            "POST",
            PUSH_PATH,
            json=push_payload(catalog, self.offering_uuid),
        )
        catalog_uuid = response.get("catalog_uuid") if isinstance(response, dict) else None
        if not catalog_uuid:
            msg = f"push_catalog returned no catalog_uuid: {response}"
            raise SoftwareCatalogPublishError(msg)
        return catalog_uuid

    def _find_previous_push(self, catalog: dict[str, Any]) -> dict[str, Any] | None:
        """The catalogue the payload writes to, if it exists.

        Waldur keeps a pushed catalogue per owning organization, and lists
        every organization's catalogues to anyone, so the lookup is limited to
        the offering's organization: another one's catalogue of the same name
        is not the one this push replaces. Without the organization nothing is
        looked up.
        """
        try:
            offering = self._request(
                self.client, "GET", self._offering_path, params={"field": ["customer_uuid"]}
            )
            customer_uuid = offering.get("customer_uuid") if isinstance(offering, dict) else None
            if not customer_uuid:
                logger.debug("Offering %s names no organization", self.offering_uuid)
                return None
            candidates = self._request(
                self.client,
                "GET",
                "/api/marketplace-software-catalogs/",
                params={
                    "name": catalog["name"],
                    "version": catalog["version"],
                    "catalog_type": catalog["catalog_type"],
                    "owner_customer_uuid": customer_uuid,
                    "page_size": 100,
                },
            )
        except SoftwareCatalogPublishError as e:
            logger.debug("Cannot look up software catalogue %s: %s", catalog["name"], e)
            return None
        for candidate in candidates:
            # The name and version filters match substrings.
            if (
                candidate.get("name") == catalog["name"]
                and candidate.get("version") == catalog["version"]
                and candidate.get("catalog_type") == catalog["catalog_type"]
            ):
                return candidate
        return None

    @staticmethod
    def _find_shared_link(
        links: list[dict[str, Any]],
        shared: SharedCatalogAvailability,
        pushed_uuid: str | None,
    ) -> dict[str, Any]:
        candidates = []
        for link in links:
            catalog = link.get("catalog") or {}
            if catalog.get("name") != shared.catalog_name:
                continue
            if shared.catalog_version and catalog.get("version") != shared.catalog_version:
                continue
            if _same_uuid(catalog.get("uuid"), pushed_uuid):
                continue
            candidates.append(link)
        if not candidates:
            name = " ".join(filter(None, [shared.catalog_name, shared.catalog_version]))
            msg = f"no catalogue {name} is linked to the offering"
            raise SoftwareCatalogPublishError(msg)
        if len(candidates) > 1:
            versions = ", ".join(sorted(str(link["catalog"].get("version")) for link in candidates))
            msg = (
                f"several versions of catalogue {shared.catalog_name} are linked "
                f"({versions}); the report must name the catalogue version"
            )
            raise SoftwareCatalogPublishError(msg)
        return candidates[0]

    def _set_availability(self, link: dict[str, Any], items: list[dict[str, Any]]) -> None:
        catalog = link.get("catalog") or {}
        result = self._request(
            self.client,
            "POST",
            f"{self._offering_path}set_software_availability/",
            json=availability_payload(link["uuid"], items),
        )
        unmatched = result.get("unmatched") or []
        logger.info(
            "Catalogue %s %s: %s versions installed, %s not installed, %d unmatched",
            catalog.get("name"),
            catalog.get("version"),
            result.get("installed"),
            result.get("not_installed"),
            len(unmatched),
        )
        if unmatched:
            logger.warning(
                "%d items name no version of catalogue %s, for example: %s",
                len(unmatched),
                catalog.get("name"),
                unmatched[:UNMATCHED_EXAMPLES],
            )


def push_payload(catalog: dict[str, Any], offering_uuid: str) -> dict[str, Any]:
    """Body of ``push_catalog`` for the cluster's catalogue."""
    return {
        **catalog,
        "sync": True,
        "offering_uuid": offering_uuid,
        "tracks_installation": True,
    }


def availability_payload(offering_catalog_uuid: str, items: list[dict[str, Any]]) -> dict[str, Any]:
    """Body of ``set_software_availability`` for a shared catalogue's link."""
    return {
        "offering_catalog_uuid": offering_catalog_uuid,
        "tracks_installation": True,
        "sync": True,
        "items": items,
    }


def dry_run_payload(report: SoftwareCatalogReport, offering_uuid: str) -> dict[str, Any]:
    """What publishing the report would send, for printing."""
    payload: dict[str, Any] = {}
    if report.catalog is not None:
        payload["push_catalog"] = push_payload(report.catalog, offering_uuid)
    if report.shared_availability:
        payload["set_software_availability"] = [
            {
                "catalog_name": shared.catalog_name,
                "catalog_version": shared.catalog_version,
                "tracks_installation": True,
                "sync": True,
                "items": shared.items,
            }
            for shared in report.shared_availability
        ]
    return payload


def get_push_client(
    offering: structures.Offering,
    settings: SoftwareCatalogSettings,
    client: AuthenticatedClient,
) -> AuthenticatedClient:
    """The client for the push: the configured push token, else ``client``."""
    if not settings.waldur_api_token:
        return client
    return utils.get_client(
        offering.waldur_api_url,
        settings.waldur_api_token,
        client.get_httpx_client().headers.get("User-Agent"),
        offering.verify_ssl,
        offering.global_proxy or None,
    )


def close_push_client(push_client: AuthenticatedClient, client: AuthenticatedClient) -> None:
    """Close a push client ``get_push_client`` opened for the push token."""
    if push_client is not client:
        push_client.get_httpx_client().close()


def collect_and_publish(
    offering: structures.Offering,
    backend: BaseBackend,
    client: AuthenticatedClient,
) -> None:
    """Collect and publish the offering's software catalogue when it is due.

    Never raises: the catalogue is best effort and must not hold up the report cycle.
    """
    try:
        settings = get_settings(offering.backend_settings)
        if settings is None or not is_due(offering.uuid, settings.interval_hours):
            return
        # Recorded before collecting, so a failing collection waits a full interval too.
        record_collection(offering.uuid)
        report = backend.get_software_catalog()
        if report is None:
            logger.info(
                "The backend of offering %s does not collect software; "
                "its software_catalog section has no effect",
                offering.name,
            )
            return
        push_client = get_push_client(offering, settings, client)
        try:
            SoftwareCatalogPublisher(client, offering.uuid, push_client).publish(report)
        finally:
            close_push_client(push_client, client)
    except Exception:
        logger.exception("Failed to publish the software catalogue of offering %s", offering.name)


def _offering_uuid(value: str) -> str:
    try:
        return uuid_lib.UUID(value).hex
    except ValueError as e:
        msg = f"not a UUID: {value}"
        raise argparse.ArgumentTypeError(msg) from e


def main() -> None:
    """Collect the software catalogue of the configured offerings now."""
    parser = argparse.ArgumentParser(
        description=(
            "Collect the software catalogue of each offering with a software_catalog "
            "section and publish it to Waldur, regardless of interval_hours"
        ),
    )
    parser.add_argument(
        "--config-file",
        "-c",
        dest="config_file_path",
        default="waldur-site-agent-config.yaml",
        help="Path to the agent configuration file; default is waldur-site-agent-config.yaml",
    )
    parser.add_argument(
        "--offering-uuid",
        "-o",
        type=_offering_uuid,
        help="Process only this offering",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        default=False,
        help=(
            "Print what would be sent as JSON on stdout, without calling Waldur; "
            "logs go to stderr"
        ),
    )
    args = parser.parse_args()
    # The daemon's liveness heartbeat is not ours to refresh: this command
    # would keep a stalled agent looking alive, or fail writing a file it
    # does not own.
    os.environ[HEARTBEAT_PATH_ENV] = os.devnull

    # Logs go to stderr, so stdout carries only the --dry-run payload.
    configuration = utils.load_configuration(
        args.config_file_path, "software-catalog", log_stream=sys.stderr
    )
    offerings = [
        offering
        for offering in configuration.waldur_offerings
        if not args.offering_uuid or _same_uuid(offering.uuid, args.offering_uuid)
    ]
    if not offerings:
        if args.offering_uuid:
            logger.error("No offering in the configuration matches %s", args.offering_uuid)
        else:
            logger.error("The configuration has no offerings")
        sys.exit(1)

    failed = False
    for offering in offerings:
        try:
            settings = get_settings(offering.backend_settings)
            if settings is None:
                logger.info("Offering %s has no software_catalog section", offering.name)
                continue
            backend, _ = utils.get_backend_for_offering(offering, "reporting_backend")
            report = backend.get_software_catalog()
        except Exception:
            logger.exception("Collecting the software catalogue of %s failed", offering.name)
            failed = True
            continue
        if report is None:
            logger.info("The backend of offering %s does not collect software", offering.name)
            continue
        if args.dry_run:
            sys.stdout.write(
                json.dumps(
                    {"offering": offering.name, **dry_run_payload(report, offering.uuid)},
                    indent=2,
                    default=str,
                )
                + "\n"
            )
            continue
        try:
            client = utils.get_client_for_offering(
                offering, configuration.waldur_user_agent, configuration.global_proxy
            )
        except Exception:
            logger.exception("Cannot connect offering %s to Waldur", offering.name)
            failed = True
            continue
        try:
            push_client = get_push_client(offering, settings, client)
            try:
                if not SoftwareCatalogPublisher(client, offering.uuid, push_client).publish(report):
                    failed = True
            finally:
                close_push_client(push_client, client)
        except Exception:
            logger.exception("Publishing the software catalogue of %s failed", offering.name)
            failed = True

    if failed:
        sys.exit(1)
