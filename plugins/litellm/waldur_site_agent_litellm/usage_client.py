"""HTTP client for LiteLLM's spend/usage API.

Reads ``GET /user/daily/activity``, LiteLLM's pre-aggregated daily spend table.

The obvious endpoint for this is ``/global/spend/report?group_by=api_key``, but it —
and ``/key/spend/report`` — are enterprise-gated, so neither works on an open-source
proxy. ``/user/daily/activity`` is not gated, is already aggregated per day (so this
never walks per-request rows), and carries each key's ``key_alias`` alongside its
hash, which removes the need for a separate hash-to-alias map.
"""

from __future__ import annotations

import logging

import httpx

from waldur_site_agent.backend.exceptions import BackendError

from .client import timeout_setting, verify_ssl_setting

logger = logging.getLogger(__name__)

DEFAULT_TIMEOUT = 30.0
DAILY_PAGE_SIZE = 100
# A defensive stop so a paging bug cannot spin forever against a live proxy.
MAX_PAGES = 1000


def _metric_values(metrics: dict) -> dict:
    """Map one breakdown entry's ``metrics`` onto the usage-row metrics.

    The two cache figures are provider prompt caching -- reads served from a cached
    prefix and writes that fill it -- and LiteLLM counts both **inside**
    ``prompt_tokens``, so they are a part of ``input_tokens``, never an addition to it.
    ``uncached_input_tokens`` is the rest: the prompt tokens charged at the model's full
    input rate. With it an offering can price uncached input, cache reads and output each
    at its own rate, splitting the input rather than discounting it. A proxy that
    predates the cache fields omits them, they read as zero, and ``uncached_input_tokens``
    is the whole prompt.
    """
    prompt = int(metrics.get("prompt_tokens") or 0)
    cache_read = int(metrics.get("cache_read_input_tokens") or 0)
    cache_write = int(metrics.get("cache_creation_input_tokens") or 0)
    return {
        "input_tokens": prompt,
        "output_tokens": int(metrics.get("completion_tokens") or 0),
        # Clamped: a provider that reports cache counts outside ``prompt_tokens``
        # would otherwise drive it negative, and Waldur refuses negative usage.
        "uncached_input_tokens": max(prompt - cache_read - cache_write, 0),
        "cache_read_tokens": cache_read,
        "cache_write_tokens": cache_write,
        "token_cost": float(metrics.get("spend") or 0.0),
    }


class LiteLLMUsageBackendError(BackendError):
    """Error raised for LiteLLM spend API failures."""


class LiteLLMUsageClient:
    """Reads per-key token usage and spend from a LiteLLM proxy."""

    def __init__(self, backend_settings: dict) -> None:
        """Initialize the client from the offering's ``backend_settings``."""
        api_url = backend_settings.get("api_url")
        if not api_url:
            msg = "LiteLLM usage backend requires 'api_url' in backend_settings"
            raise LiteLLMUsageBackendError(msg)
        api_token = backend_settings.get("api_token")
        if not api_token:
            msg = "LiteLLM usage backend requires 'api_token' in backend_settings"
            raise LiteLLMUsageBackendError(msg)

        self.api_url = str(api_url).rstrip("/")
        self.api_token = str(api_token)
        self.verify_ssl = verify_ssl_setting(backend_settings)
        self.timeout = timeout_setting(backend_settings)
        # One pooled client for the instance: a month of usage is walked a page at a
        # time, and a fresh client per page would pay a TCP and TLS handshake for each.
        self.session = httpx.Client(
            timeout=self.timeout,
            verify=self.verify_ssl,
            headers=self._headers(),
        )

    def _headers(self) -> dict:
        return {"Authorization": f"Bearer {self.api_token}"}

    def close(self) -> None:
        """Release the pooled connections."""
        self.session.close()

    def ping(self) -> bool:
        """Return True when the proxy is healthy and its spend database is live.

        Authenticated like every other call: ``/health/readiness`` is open on a stock
        proxy, but one configured to require a key answers 401, and an unauthenticated
        probe would report the backend permanently down.
        """
        try:
            response = self.session.get(f"{self.api_url}/health/readiness")
            if response.status_code != httpx.codes.OK:
                return False
            payload = response.json()
        except (httpx.HTTPError, ValueError):
            logger.exception("LiteLLM usage ping failed")
            return False
        return isinstance(payload, dict) and payload.get("db") == "connected"

    def _fetch_page(self, start_date: str, end_date: str, page: int) -> dict:
        params: dict[str, str | int] = {
            "start_date": start_date,
            "end_date": end_date,
            "page": page,
            "page_size": DAILY_PAGE_SIZE,
            # The proxy can otherwise omit the day still in progress, which would
            # report a month's usage as zero for every cycle until the day rolls over.
            "include_current_utc_day": "true",
        }
        try:
            response = self.session.get(f"{self.api_url}/user/daily/activity", params=params)
            response.raise_for_status()
            payload = response.json()
        except httpx.HTTPStatusError as exc:
            msg = (
                "LiteLLM /user/daily/activity failed: "
                f"{exc.response.status_code} {exc.response.text}"
            )
            raise LiteLLMUsageBackendError(msg) from exc
        except httpx.HTTPError as exc:
            msg = f"LiteLLM /user/daily/activity request error: {exc}"
            raise LiteLLMUsageBackendError(msg) from exc
        except ValueError as exc:
            msg = f"LiteLLM /user/daily/activity returned invalid JSON: {exc}"
            raise LiteLLMUsageBackendError(msg) from exc
        return payload if isinstance(payload, dict) else {}

    def get_user_usage_rows(self, start_date: str, end_date: str) -> list:
        """Return one row per (day, user, key) in the inclusive ``YYYY-MM-DD`` range.

        Each row is ``{"date", "user_id", "key_alias", "key_hash"}`` plus the metrics
        ``_metric_values`` reads, where ``key_alias`` and ``key_hash`` may be ``None``. A
        row with no per-key split also carries ``day_key_aliases`` and ``day_key_hashes``:
        the alias and hash of every key served on that day, in the same order, from the
        ``api_keys`` breakdown, ``None`` for a key without an alias.

        ``date`` is the proxy's UTC day (``YYYY-MM-DD``) the row was bucketed under. It
        is what lets the caller bill the day to whoever owned the address on that day,
        rather than to whoever owns it when the report runs.

        This is the chat surface's usage. Open WebUI authenticates every request with
        one shared virtual key and forwards the signed-in person's address, which the
        proxy stamps onto the record's ``user_id`` -- so the traffic is invisible in the
        ``api_keys`` breakdown (it belongs to a key this plugin does not own) and shows
        up only here, under ``breakdown.entities``, which ``/user/daily/activity``
        indexes by user id.

        The two breakdowns describe the **same** records from different angles, so a
        caller that sums both double-counts. That is why the key each row was served on
        is carried out alongside the user: it is what lets the caller drop the rows it
        has already attributed by alias. Requests on a key with no user attached -- every
        key this plugin mints -- land in LiteLLM's ``"Unassigned"`` bucket, which no
        managed address ever matches, so the common case separates cleanly on its own.
        """
        rows: list = []
        for result in self._walk_results(start_date, end_date):
            # The day alone: ownership periods are compared as ``YYYY-MM-DD`` strings,
            # and a timestamp tail would put the last day of a period outside it.
            date = str(result.get("date") or "")[:10]
            breakdown = result.get("breakdown") or {}
            entities = breakdown.get("entities") or {}
            day_aliases: list | None = None
            day_hashes: list = []
            for user_id, record in entities.items():
                if not isinstance(record, dict):
                    continue
                by_key = record.get("api_key_breakdown") or {}
                if by_key:
                    for key_hash, key_record in by_key.items():
                        row = self._to_user_row(date, str(user_id), key_record, str(key_hash))
                        if row is not None:
                            rows.append(row)
                    continue
                # No per-key split (an older proxy, or a record the proxy could not
                # resolve a key for). The entity total cannot be told apart from the
                # alias rows, and the address on it is whatever the request's header
                # said: someone calling with their own key can name another person's.
                # So it goes out with the day's keys, and the caller counts it only
                # when none of them is a key it bills by alias.
                row = self._to_user_row(date, str(user_id), record)
                if row is not None:
                    if day_aliases is None:
                        day_aliases = self._day_key_aliases(breakdown)
                        day_hashes = [str(key_hash) for key_hash in breakdown.get("api_keys") or {}]
                    row["day_key_aliases"] = day_aliases
                    row["day_key_hashes"] = day_hashes
                    rows.append(row)
        return rows

    @staticmethod
    def _day_key_aliases(breakdown: dict) -> list:
        """The alias of every key in one day's ``api_keys`` breakdown, ``None`` if unset."""
        aliases: list = []
        for record in (breakdown.get("api_keys") or {}).values():
            metadata = record.get("metadata") if isinstance(record, dict) else None
            alias = metadata.get("key_alias") if isinstance(metadata, dict) else None
            aliases.append(str(alias) if alias else None)
        return aliases

    @staticmethod
    def _to_user_row(
        date: str, user_id: str, record: object, key_hash: str | None = None
    ) -> dict | None:
        """Map one entity (or entity-by-key) entry onto a usage row.

        ``key_hash`` is the hash the entity-by-key entry is indexed on, ``None`` for an
        entity total: it names a key with no alias, such as an Open WebUI shared key
        configured by hash (``openwebui.shared_keys``).
        """
        if not isinstance(record, dict):
            return None
        alias = (record.get("metadata") or {}).get("key_alias")
        return {
            "date": date,
            "user_id": user_id,
            "key_alias": str(alias) if alias else None,
            "key_hash": key_hash,
            **_metric_values(record.get("metrics") or {}),
        }

    def _walk_results(self, start_date: str, end_date: str) -> list:
        """Return every daily ``results`` entry in the range, one page at a time.

        Raises when the walk reaches ``MAX_PAGES`` with pages still to come, rather
        than returning what it has: a month's usage is reported whole and may go down,
        so a truncated month would overwrite a complete one in Waldur. Each distinct
        ``user_id`` a request header names adds rows, so a key holder can push the
        count towards the cap.
        """
        results: list = []
        page = 1
        while True:
            if page > MAX_PAGES:
                msg = (
                    f"LiteLLM /user/daily/activity had more than {MAX_PAGES} pages for "
                    f"{start_date}..{end_date}; not reporting a partial period"
                )
                raise LiteLLMUsageBackendError(msg)
            payload = self._fetch_page(start_date, end_date, page)
            batch = payload.get("results") or []
            results.extend(item for item in batch if isinstance(item, dict))
            # An empty page ends the walk whatever the metadata claims. The metadata
            # alone is not a safe stop: a proxy that leaves ``has_more`` set, or reports
            # it without a ``total_pages``, never satisfies the condition below, and the
            # loop would spend all MAX_PAGES requests inside one reporting pass. A page
            # that carried nothing has nothing after it either.
            if not batch:
                break
            metadata = payload.get("metadata") or {}
            total_pages = metadata.get("total_pages") or 0
            if not metadata.get("has_more") and page >= total_pages:
                break
            page += 1
        return results

    def get_usage_rows(self, start_date: str, end_date: str) -> list:
        """Return one usage row per (day, key) in the inclusive ``YYYY-MM-DD`` range.

        Each row is ``{"date", "key_alias"}`` plus the metrics ``_metric_values`` reads,
        ``date`` being the proxy's UTC day the row was bucketed under.
        Rows are *not* aggregated here — a key appears once per day it was used, and
        the caller sums them.

        Only ``breakdown.api_keys`` is read. The same numbers also appear under
        ``breakdown.models`` and ``breakdown.model_groups``, split by model and by
        model group respectively; walking more than one of those breakdowns would
        count the same spend two or three times.
        """
        rows: list = []
        for result in self._walk_results(start_date, end_date):
            date = str(result.get("date") or "")[:10]
            api_keys = (result.get("breakdown") or {}).get("api_keys") or {}
            for record in api_keys.values():
                row = self._to_row(record)
                if row is not None:
                    rows.append({"date": date, **row})
        return rows

    @staticmethod
    def _to_row(record: object) -> dict | None:
        """Map one ``api_keys`` breakdown entry onto a usage row.

        Keyed by alias rather than by the hash the breakdown is indexed on: a rotation
        that goes through delete-and-mint changes the hash while keeping the alias, so
        attributing by hash would split one slot's month across two identities.
        """
        if not isinstance(record, dict):
            return None
        alias = (record.get("metadata") or {}).get("key_alias")
        if not alias:
            # A key minted outside the agent with no alias, or one the proxy could not
            # resolve (it keeps a deleted key's alias from its deleted-key table, and
            # loses it only when that table cannot be read), has no alias to attribute
            # usage to. Counting it against nothing is correct.
            return None
        return {
            "key_alias": str(alias),
            **_metric_values(record.get("metrics") or {}),
        }
