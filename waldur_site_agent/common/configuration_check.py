"""Whether the configuration an agent loaded from Waldur is still the one Waldur serves.

An offering with ``configuration_source: waldur`` is loaded once, at start. A later
change in Waldur (its agent configuration, components, periodic usage policy or
name) changes the version Waldur serves, but the agent keeps running what it
loaded: there is no reload, by design. This check tells that a restart is needed,
and what changed.

Periodically, for each such offering, the agent reports the version it loaded to
``POST marketplace-site-agent-identities/{uuid}/report_configuration/``. Waldur
records it for this agent process, so it can show the agent as current or behind,
and answers with the version it serves now and what changed since. The diff is
computed by Waldur, which keeps a digest of every version it served: one
implementation for the agent and the UI. It names keys only, role backends by
name; a value is never part of it, so a credential kept under a key no schema
marks as secret cannot reach the log.

A Waldur without the endpoint is skipped for the offering with one info message.
It is told by a 404 for an identity the agent has just looked up: a 404 for a
cached identity may only mean the identity was deleted and registered again, so
the identity is looked up once more first.

One run is bounded, as it runs in the agent's main loop between heartbeats: a
Waldur that cannot be reached or times out is not tried again for its other
offerings in the same run, and the run stops at ``RUN_DEADLINE``; the offerings
left are checked on the next tick.

The endpoint is called through the HTTP client of ``AuthenticatedClient``
rather than a generated SDK function, so the agent does not wait for a client
release, as ``configuration_source`` does.
"""

from __future__ import annotations

import time
from typing import Any

import httpx

from waldur_site_agent.backend import logger
from waldur_site_agent.common import (
    WALDUR_SITE_AGENT_CONFIGURATION_CHECK_PERIOD_MINUTES,
    configuration_source,
    structures,
    utils,
)

CHECK_INTERVAL = WALDUR_SITE_AGENT_CONFIGURATION_CHECK_PERIOD_MINUTES * 60
# Advisory, like the drift check of a local configuration: give up sooner than a load.
CHECK_TIMEOUT = configuration_source.DRIFT_TIMEOUT

IDENTITIES_PATH = "/api/marketplace-site-agent-identities/"
# How long one run may take, well below the liveness heartbeat's max age.
RUN_DEADLINE = 60.0


def report_path(identity_uuid: str) -> str:
    """Path of the report endpoint, relative to the client's base URL."""
    return f"{IDENTITIES_PATH}{identity_uuid}/report_configuration/"


def identity_name(offering: structures.Offering) -> str:
    """The name the agent registers its identity for the offering under."""
    return f"agent-{offering.uuid}"


def describe_change(change: dict[str, Any]) -> str:
    """One change as the warning names it: never a value, only what it is."""
    section = change.get("section")
    key = change.get("key", "")
    kind = change.get("change", "changed")
    if section == "role":
        old = change.get("old_backend") or "-"
        new = change.get("new_backend") or "-"
        return f"role {key} ({old} -> {new})"
    if section == "component":
        fields = change.get("fields") or []
        if kind == "changed" and fields:
            return f"component {key} ({', '.join(fields)})"
        return f"component {key} {kind}"
    label = {
        "offering": "offering",
        "setting": "setting",
        "backend_setting": "backend setting",
        "policy": "policy",
    }.get(str(section), str(section))
    suffix = "" if kind == "changed" else f" {kind}"
    return f"{label} {key}{suffix}"


class ConfigurationCheck:
    """Reports the loaded configuration version and warns when a restart is needed.

    Driven by the agent's main loops through ``tick``, as their other periodic
    passes are. The first tick checks at once, so Waldur learns the loaded version
    soon after a start; later ones every ``interval`` seconds. ``interval`` 0
    disables it.
    """

    def __init__(
        self,
        configuration: structures.WaldurAgentConfiguration,
        interval: float = CHECK_INTERVAL,
        timeout: float = CHECK_TIMEOUT,
    ) -> None:
        """Constructor."""
        self.configuration = configuration
        self.interval = interval
        self.timeout = timeout
        self._last_run: float | None = None
        self._identity_uuids: dict[str, str] = {}
        self._unsupported: set[str] = set()

    def tick(self, now: float) -> None:
        """Run the check when its interval has elapsed."""
        if self.interval <= 0:
            return
        if self._last_run is not None and now - self._last_run < self.interval:
            return
        self._last_run = now
        self.run()

    def offerings(self) -> list[structures.Offering]:
        """The offerings whose configuration the agent loaded from Waldur."""
        return [
            offering
            for offering in self.configuration.waldur_offerings
            if offering.configuration_source == configuration_source.SOURCE_WALDUR
            and offering.configuration_version
            and offering.waldur_offering_uuid not in self._unsupported
        ]

    def run(self, deadline: float = RUN_DEADLINE) -> None:
        """Check every offering loaded from Waldur; a failure skips only that offering.

        A Waldur that cannot be reached or times out is skipped for its other
        offerings in this run, and the run stops after ``deadline`` seconds.
        """
        started = time.monotonic()
        unreachable: set[str] = set()
        for offering in self.offerings():
            if time.monotonic() - started >= deadline:
                logger.info(
                    "Configuration check stopped after %.0f seconds; the offerings "
                    "left are checked next time",
                    deadline,
                )
                return
            if offering.waldur_api_url in unreachable:
                continue
            try:
                self.check(offering)
            except Exception as exc:
                if isinstance(exc, (httpx.ConnectError, httpx.TimeoutException)):
                    unreachable.add(offering.waldur_api_url)
                self._cannot_check(offering, exc)

    @staticmethod
    def _cannot_check(offering: structures.Offering, exc: Exception) -> None:
        # The exception names the URL and the status, never a response body.
        logger.warning(
            "Offering %s (%s): cannot check whether its configuration is current: %s",
            offering.name,
            offering.waldur_offering_uuid,
            exc,
        )

    def check(self, offering: structures.Offering) -> dict[str, Any] | None:
        """Report the offering's loaded version and warn if Waldur serves another.

        Returns Waldur's answer, or None when there is none to act on.
        """
        with utils.get_client_for_offering(
            offering, self.configuration.waldur_user_agent, timeout=self.timeout
        ) as client:
            http = client.get_httpx_client()
            key = offering.waldur_offering_uuid
            cached = key in self._identity_uuids
            identity_uuid = self._identity_uuid(offering, http)
            if identity_uuid is None:
                return None
            response = self._report(offering, http, identity_uuid)
            if response.status_code == httpx.codes.NOT_FOUND and cached:
                # The identity may have been deleted, or registered again
                # under another UUID: look it up again before deciding.
                self._identity_uuids.pop(key, None)
                identity_uuid = self._identity_uuid(offering, http)
                if identity_uuid is None:
                    return None
                response = self._report(offering, http, identity_uuid)
        if response.status_code == httpx.codes.NOT_FOUND:
            # The identity was found just now, so the endpoint is missing.
            self._unsupported.add(offering.waldur_offering_uuid)
            self._identity_uuids.pop(offering.waldur_offering_uuid, None)
            logger.info(
                "Offering %s (%s): Waldur does not tell which configuration version is "
                "current; the check is skipped for it",
                offering.name,
                offering.waldur_offering_uuid,
            )
            return None
        response.raise_for_status()
        status = response.json()
        if not isinstance(status, dict):
            return None
        if status.get("restart_needed"):
            self._warn(offering, status)
        return status

    def _report(
        self, offering: structures.Offering, http: httpx.Client, identity_uuid: str
    ) -> httpx.Response:
        return http.post(
            report_path(identity_uuid),
            json={
                "agent_mode": self.configuration.waldur_site_agent_mode,
                "configuration_version": offering.configuration_version,
            },
        )

    def _identity_uuid(self, offering: structures.Offering, http: httpx.Client) -> str | None:
        cached = self._identity_uuids.get(offering.waldur_offering_uuid)
        if cached:
            return cached
        response = http.get(
            IDENTITIES_PATH,
            params={
                "name": identity_name(offering),
                "offering_uuid": offering.waldur_offering_uuid,
            },
        )
        if response.status_code == httpx.codes.NOT_FOUND:
            # No agent identities in this Waldur at all.
            self._unsupported.add(offering.waldur_offering_uuid)
            logger.info(
                "Offering %s (%s): Waldur has no agent identities; the configuration "
                "check is skipped for it",
                offering.name,
                offering.waldur_offering_uuid,
            )
            return None
        response.raise_for_status()
        identities = response.json()
        if not isinstance(identities, list) or not identities:
            # Registered by the processing pass; the next check finds it.
            logger.debug(
                "Offering %s: no agent identity yet, configuration check postponed",
                offering.name,
            )
            return None
        if len(identities) > 1:
            logger.warning(
                "Offering %s (%s): %d agent identities are named %s; the configuration "
                "version is reported for the first",
                offering.name,
                offering.waldur_offering_uuid,
                len(identities),
                identity_name(offering),
            )
        uuid = str(identities[0].get("uuid") or "")
        if not uuid:
            return None
        self._identity_uuids[offering.waldur_offering_uuid] = uuid
        return uuid

    def _warn(self, offering: structures.Offering, status: dict[str, Any]) -> None:
        changes = [change for change in status.get("changes") or [] if isinstance(change, dict)]
        changed_keys = [describe_change(change) for change in changes]
        if changed_keys:
            what = "changed: " + "; ".join(changed_keys)
        elif status.get("changes_known") is False:
            what = "Waldur no longer keeps the loaded version, so what changed is not known"
        else:
            what = "no change is listed"
        logger.warning(
            "Offering %s (%s): restart needed - the agent runs configuration version %s "
            "but Waldur serves %s; %s. The agent keeps the loaded configuration until "
            "it is restarted",
            offering.name,
            offering.waldur_offering_uuid,
            offering.configuration_version,
            status.get("current_version") or "unknown",
            what,
            configuration_restart_needed=True,
            configuration_version=offering.configuration_version,
            served_configuration_version=status.get("current_version"),
            configuration_changes=changed_keys,
        )
