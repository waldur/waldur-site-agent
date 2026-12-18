"""GB-day storage metering from croit's statistics subsystem.

croit keeps a stored-bytes series per user and per bucket; this integrates it over
the billing period. Users and buckets are managed and listed through RGW (the
management backend this class builds on); croit is reached only for statistics,
with credentials of its own in ``croit_reporting``::

    backend_type: ceph_s3
    order_processing_backend: ceph_s3
    membership_sync_backend: ceph_s3
    reporting_backend: croit_usage

Tenanted users -- every resource since one tenant per resource -- and RGW account
resources are metered per bucket: croit's per-user graph cannot name a tenanted
user, and attributes an account's storage to its buckets, not its users.
"""

import json
from decimal import Decimal
from pathlib import Path

from waldur_api_client.models.resource import Resource as WaldurResource
from waldur_site_agent.backend import structures
from waldur_site_agent.backend.exceptions import BackendError
from waldur_site_agent.common import usage_rounding

from .access import reporting_factor
from .backend import (
    _MIN_SERIES_POINTS,
    _SECONDS_PER_DAY,
    CephS3Backend,
    _is_measurable,
    _to_usage_units,
    logger,
)
from .clients.croit import CroitClient
from .periods import BillingPeriodMixin
from .tenant import split

# Months whose bucket sets are kept: a year and the current month, so a past
# period recomputed by the historical loader still knows the buckets deleted in it.
_LEDGER_MONTHS_KEPT = 13


def _until_last_reading(datapoints: list) -> list:
    """Cut a bucket series after its last real reading.

    A deleted bucket keeps its series, and croit fills every interval after the
    deletion with null. The integrator carries the previous reading across a null
    -- right for a gap in a live user's telemetry, wrong here, where it would
    bill a deleted bucket until the month ends. Trailing nulls are therefore
    dropped: for a bucket that still exists they are samples croit has not taken
    yet, and since every pass recomputes the period, they are billed as soon as
    they arrive.
    """
    for index in range(len(datapoints) - 1, -1, -1):
        if datapoints[index].get("v") is not None:
            return datapoints[: index + 1]
    return []


class _BucketLedger:
    """Every bucket an account resource has held during a billing period.

    croit keeps a deleted bucket's series, but nothing lists a bucket once it is
    gone. Without this, deleting a bucket on the 20th would drop its first nineteen
    days from the month's total at the next report. In memory for the life of the
    agent process, and in ``state_file`` too when one is configured, so a restart
    does not forget the buckets deleted before it.
    """

    def __init__(self, state_file: str = "") -> None:
        self.state_file = state_file
        self._seen: dict = {}
        self._dirty = False
        if state_file and Path(state_file).exists():
            try:
                with Path(state_file).open() as handle:
                    loaded = json.load(handle)
                if isinstance(loaded, dict):
                    self._seen = loaded
            except (OSError, ValueError) as e:
                logger.warning("Ignoring unreadable bucket ledger %s: %s", state_file, e)

    def remember(self, username: str, period_start: int, buckets: list) -> list:
        """Record the buckets listed now; return every bucket seen this period.

        The answer is taken before pruning, and the period asked about is never
        pruned: a historical recompute of a month older than those kept must still
        get that month's buckets back, not a KeyError.
        """
        periods = self._seen.setdefault(username, {})
        key = str(period_start)
        seen = sorted(set(periods.get(key, [])) | set(buckets))
        if seen != periods.get(key):
            periods[key] = seen
            self._dirty = True
        for old in sorted(periods, key=int)[:-_LEDGER_MONTHS_KEPT]:
            if old != key:
                del periods[old]
                self._dirty = True
        return seen

    def seen(self, username: str, period_start: int) -> list:
        return list(self._seen.get(username, {}).get(str(period_start), []))

    def flush(self) -> None:
        """Write the ledger out, once per reporting pass and only if it changed."""
        if self._dirty:
            self._save()
            self._dirty = False

    def _save(self) -> None:
        if not self.state_file:
            return
        tmp = self.state_file + ".tmp"
        try:
            with Path(tmp).open("w") as handle:
                json.dump(self._seen, handle)
            Path(tmp).replace(self.state_file)
        except OSError as e:
            logger.warning("Could not save bucket ledger %s: %s", self.state_file, e)


class CroitUsageBackend(BillingPeriodMixin, CephS3Backend):
    """The management backend plus the GB-day metering only croit can do."""

    def __init__(
        self, backend_settings: dict, backend_components: dict[str, dict]
    ) -> None:
        """Build a management backend and croit's statistics client.

        Failing here rather than at the first reporting pass: a reporting backend
        that silently measures nothing looks exactly like a tenant that stored
        nothing, and the difference only shows up on an invoice.
        """
        super().__init__(backend_settings, backend_components)
        reporting = backend_settings.get("croit_reporting") or {}
        if not isinstance(reporting, dict) or not reporting.get("api_url"):
            msg = (
                "croit_usage reads croit's statistics, so it needs croit's address "
                "and credentials in croit_reporting (api_url plus token, or "
                "username and password). Plain Ceph has no stored-bytes series to "
                "integrate; use rgw_usage there"
            )
            raise ValueError(msg)
        if not reporting.get("token") and not (
            reporting.get("username") and reporting.get("password")
        ):
            msg = "croit_reporting needs either 'token' or both 'username' and 'password'"
            raise ValueError(msg)
        # Statistics only: users and buckets are read through RGW (self.client).
        self.croit_client = CroitClient(
            api_url=reporting["api_url"],
            username=reporting.get("username"),
            password=reporting.get("password"),
            token=reporting.get("token"),
            verify_ssl=reporting.get("verify_ssl", True),
            timeout=reporting.get("timeout", 30),
        )
        self._bucket_ledger = _BucketLedger(str(reporting.get("bucket_state_file") or ""))

        # Usernames whose usage the last report actually measured. See
        # _pull_backend_resource: an unread series must not become a zero.
        self._reported_usernames: set = set()

    def _apply_usage_policy(
        self, resource_backend_id: str, info: structures.BackendResourceInfo
    ) -> structures.BackendResourceInfo | None:
        """Keep measured usage, and drop the resource when there was none.

        The base implementation fills every component with 0 when
        ``_get_usage_report`` omits the resource. That is right for a backend where
        "no usage record" means "used nothing", and wrong here: the reported figure
        is a period-to-date accrual, so a croit outage would submit 0 and overwrite
        the month's GB-days with it. Skipping the resource instead leaves the last
        good value in place, and the next successful pass recomputes the whole
        period from the series anyway.
        """
        # Nothing is asked of the usage payload: the base pull always sets
        # TOTAL_ACCOUNT_USAGE, zero-filling it when the report omits the resource.
        # Whether this pass actually measured anything is what _reported_usernames
        # answers, and it is the only thing that can be asked here.
        if resource_backend_id not in self._reported_usernames:
            logger.warning(
                "Usage for %s could not be read, so it is not being reported; the "
                "period's accrued total is left as it stands",
                resource_backend_id,
            )
            return None

        return info

    @staticmethod
    def _integrate_gb_days(
        datapoints: list[dict],
        unit_factor: float,
        period_end: int | None = None,
    ) -> Decimal:
        """Area under the storage curve, in component units times days.

        Each datapoint is one rectangle: the reading, held until the next sample.
        Step rather than trapezoid because storage really does hold its value
        until a discrete upload or delete changes it.

        ``period_end`` closes the last rectangle. Without it the final reading
        spans nothing and is dropped, which is the entire measured consolidation
        error — negligible at 180 s buckets and 2.13% at 6098 s ones. Pinning the
        end makes the figure correct at any resolution instead of relying on
        maxDataPoints being large enough for the dropped bucket to be small.

        The closing rectangle is capped at one sampling interval. Running it all the
        way to ``period_end`` would bill the last known reading across an arbitrarily
        long gap, so an outage of croit's statistics subsystem would silently inflate
        the invoice for the rest of the month rather than merely stop updating it.

        A null value *between* samples is missing telemetry, so the previous reading
        is carried across it. Skipping that interval would bill it at zero, turning a
        metrics outage into a silent discount.
        """
        divisor = Decimal(str(unit_factor)) if unit_factor > 0 else Decimal(1)
        total = Decimal(0)
        last: Decimal | None = None

        boundaries = [point["t"] for point in datapoints]
        if period_end is not None and len(boundaries) >= _MIN_SERIES_POINTS:
            step = boundaries[-1] - boundaries[-2]
            closing = min(period_end, boundaries[-1] + step)
            if closing > boundaries[-1]:
                boundaries.append(closing)

        # boundaries[1:] is one shorter than datapoints unless a closing edge was
        # appended, so the last reading is dropped when there is nothing to close it.
        for point, next_t in zip(datapoints, boundaries[1:], strict=False):
            raw = point.get("v")
            value = last if raw is None else Decimal(str(raw))
            if value is None:
                continue
            last = value
            seconds = Decimal(next_t - point["t"])
            total += (value / divisor) * (seconds / _SECONDS_PER_DAY)

        return total

    def _get_usage_report(
        self, resource_backend_ids: list[str]
    ) -> dict[str, dict[str, dict[str, float]]]:
        """Collect GB-day storage usage for the current billing period.

        The price list bills per GB per day, and Waldur multiplies a usage
        component's price by its quantity flat — the PER_DAY proration in invoicing
        applies only to fixed components. So the days live inside the quantity, as
        the integral of held bytes over the period.

        Recomputed from the period start on every pass rather than accumulated,
        which makes the figure absolute: idempotent, and self-healing after an
        outage, with no state on the agent side.

        Args:
            resource_backend_ids: List of S3 usernames

        Returns:
            The shape the reporter expects — see BaseBackend._get_usage_report::

                {"<s3 user>": {"TOTAL_ACCOUNT_USAGE": {"s3_storage": 12.5}}}

            Values are in Waldur units (GB-days), with unit_factor applied. A
            resource whose series could not be read is absent from the report
            rather than present with a zero, which would overwrite the period's
            accrued total.
        """
        # One clock reading for both ends, so they cannot straddle a month boundary.
        instant = self._now()
        return self._collect_usage(
            resource_backend_ids, self._billing_period_start(instant), int(instant.timestamp())
        )

    def get_usage_report_for_period(
        self,
        resource_backend_ids: list[str],
        year: int,
        month: int,
        waldur_resource: WaldurResource | None = None,
    ) -> dict:
        """Recompute a past month's GB-days with both window ends pinned.

        The current-period report is capped at the moment of the last pass before
        rollover, so the month's tail is otherwise never billed and an agent outage
        across the boundary becomes a permanent under-bill. croit keeps the series,
        so the period is simply integrated again.
        """
        del waldur_resource
        period_start, period_end = self._period_bounds(year, month)
        report = self._collect_usage(resource_backend_ids, period_start, period_end)
        if self.historical_load:
            # The loader reads a missing resource as "no usage" and, with
            # --reconcile-stale, zeroes the month; the base class asks a backend
            # that cannot measure a period to raise instead.
            unmeasured = sorted(set(resource_backend_ids) - set(report))
            if unmeasured:
                raise BackendError(
                    f"croit has no measurable storage series for {year}-{month:02d} "
                    f"for {', '.join(unmeasured)}; refusing to report that period "
                    "rather than have it read as zero"
                )
        return report

    def _collect_usage(
        self, resource_backend_ids: list[str], period_start: int, period_end: int
    ) -> dict[str, dict[str, dict[str, float]]]:
        """Integrate each user's storage series over one window."""
        report: dict[str, dict[str, dict[str, float]]] = {}
        # _pull_backend_resource needs to distinguish "measured zero" from "could
        # not measure"; the report alone cannot say which, once the base class has
        # zero-filled it.
        self._reported_usernames = set()

        storage_components = self._storage_components()

        for backend_id in resource_backend_ids:
            # Keyed by backend id, which the core looks usage up by; croit is asked
            # about the user that id names.
            username = backend_id
            try:
                username = self._rgw_uid(backend_id)
                if self.rgw_accounts or split(username)[0]:
                    # Per bucket: an account's storage belongs to the account, not
                    # its users, and croit's per-user graph cannot name a tenanted
                    # user at all -- but it names a tenanted bucket.
                    usage = self._bucket_usage(
                        username, period_start, period_end, storage_components
                    )
                    if usage:
                        report[backend_id] = {"TOTAL_ACCOUNT_USAGE": usage}
                        self._reported_usernames.add(backend_id)
                        logger.debug("Bucket-summed usage for %s: %s", username, usage)
                    continue

                datapoints = self.croit_client.get_user_storage_series(
                    username, period_start, period_end
                )
                if not _is_measurable(datapoints):
                    logger.warning(
                        "Storage series for user %s carries no measurable reading "
                        "(%d datapoint(s), %d non-null); skipping its usage report",
                        username,
                        len(datapoints),
                        sum(1 for point in datapoints if point.get("v") is not None),
                    )
                    continue

                # Reported regardless of accounting type. A limit component's usage
                # is display-only in Waldur -- it never reaches an invoice item --
                # so reporting it cannot affect billing either way, and reporting
                # the same figure in both modes means flipping the accounting type
                # cannot silently change what the agent measures.
                usage = {
                    name: _to_usage_units(
                        self._integrate_gb_days(
                            datapoints,
                            reporting_factor(config),
                            period_end=period_end,
                        ),
                        usage_rounding.component_rounding(storage_components, name),
                    )
                    for name, config in storage_components.items()
                }

                if usage:
                    # The reporter reads TOTAL_ACCOUNT_USAGE and skips the resource
                    # without it. There is exactly one S3 user per resource, so the
                    # total is that user's usage; per-user entries would key on
                    # Waldur offering users, which this backend does not manage.
                    report[backend_id] = {"TOTAL_ACCOUNT_USAGE": usage}
                    self._reported_usernames.add(backend_id)
                    logger.debug("Usage for user %s: %s", username, usage)

            except Exception as e:
                logger.error("Failed to collect usage for user %s: %s", username, e)

        self._bucket_ledger.flush()
        logger.info("Collected usage report for %d users", len(report))
        return report

    def _bucket_usage(
        self,
        username: str,
        period_start: int,
        period_end: int,
        storage_components: dict,
    ) -> dict:
        """GB-days as the sum over every bucket the resource held this period.

        For an account resource, and for a tenanted user, whose storage croit's
        per-user graph cannot report. Interim for accounts, until croit can report
        an account as a whole. Integrals add, so
        each bucket is integrated on its own and the results summed; a bucket croit
        has not sampled yet contributes nothing until it has.

        Returns:
            Usage by component, or {} when nothing could be measured -- which the
            caller turns into "not reported", never into a zero. That includes an
            account with no bucket known this period: after an agent restart
            without a state file that is indistinguishable from an account whose
            buckets were all deleted, and a zero would wipe the period's accrual.
        """
        # Listing through the root user returns every bucket of the account,
        # including those its IAM users created.
        # croit's listing spells a tenanted bucket "tenant:bucket", RGW's gives the
        # bare name; the ledger and the statistics both want the bare one. A
        # bucket name cannot contain ":", so the split is unambiguous.
        current = [
            bucket["name"].rpartition(":")[2]
            for bucket in self.client.get_user_buckets(username)
        ]
        buckets = self._bucket_ledger.remember(username, period_start, current)
        if not buckets:
            logger.info(
                "%s holds no bucket this period; nothing to report",
                username,
            )
            return {}
        tenant = split(username)[0]

        series = {}
        for bucket in buckets:
            datapoints = _until_last_reading(
                self.croit_client.get_bucket_storage_series(
                    bucket, tenant, period_start, period_end
                )
            )
            if _is_measurable(datapoints):
                series[bucket] = datapoints
            else:
                logger.info(
                    "No measurable croit series yet for bucket %s of %s",
                    bucket,
                    username,
                )
        if not series:
            logger.warning(
                "None of the %d bucket(s) of %s has a measurable croit series; "
                "skipping its usage report",
                len(buckets),
                username,
            )
            return {}

        return {
            name: _to_usage_units(
                sum(
                    (
                        self._integrate_gb_days(
                            datapoints, reporting_factor(config), period_end=period_end
                        )
                        for datapoints in series.values()
                    ),
                    Decimal(0),
                ),
                usage_rounding.component_rounding(storage_components, name),
            )
            for name, config in storage_components.items()
        }
