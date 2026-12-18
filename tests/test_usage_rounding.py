"""Usage rounded up rather than to nearest, per component (``usage_rounding``)."""

from __future__ import annotations

import datetime
from decimal import Decimal

import pytest

from waldur_site_agent.common import spending_limits, usage_accrual, usage_rounding
from waldur_site_agent.common.structures import BackendComponent

UTC = datetime.timezone.utc
DAY = 86400
UP = usage_rounding.UP
NEAREST = usage_rounding.NEAREST


class TestRoundUsage:
    def test_nearest_is_what_the_agent_always_did(self):
        for amount in (0.0014, 0.005, 0.0149, 2.675, 100.126, 0.0):
            assert usage_rounding.round_usage(amount) == round(amount, 2)
            assert usage_rounding.round_usage(amount, NEAREST) == round(amount, 2)

    @pytest.mark.parametrize(
        ("amount", "expected"),
        [
            (0.0014, 0.01),
            (0.01, 0.01),
            (0.010001, 0.02),
            (2.8194, 2.82),
            (31.0, 31.0),
            (0.0, 0.0),
            (Decimal("0.001410"), 0.01),
        ],
    )
    def test_up_bills_any_usage(self, amount, expected):
        assert usage_rounding.round_usage(amount, UP) == expected

    def test_float_noise_does_not_round_up_a_whole_step(self):
        noisy = 0.1 + 0.2 - 0.27  # 0.030000000000000027
        assert noisy != 0.03
        assert usage_rounding.round_usage(noisy, UP) == 0.03
        assert usage_rounding.round_usage(Decimal("0.030000"), UP) == 0.03

    def test_a_non_finite_figure_is_left_to_the_callers_guards(self):
        assert usage_rounding.round_usage(float("inf"), UP) == float("inf")


class TestComponentRounding:
    def test_unset_or_unknown_is_nearest(self):
        components = {"a": {}, "b": {"usage_rounding": "up"}, "c": {"usage_rounding": "down"}}
        assert usage_rounding.component_rounding(components, "a") == NEAREST
        assert usage_rounding.component_rounding(components, "b") == UP
        assert usage_rounding.component_rounding(components, "c") == NEAREST
        assert usage_rounding.component_rounding(components, "missing") == NEAREST

    def test_the_setting_is_validated_in_the_configuration(self):
        base = {"measured_unit": "TiB-day", "accounting_type": "usage", "label": "Storage"}
        assert BackendComponent(**base).usage_rounding == NEAREST
        assert BackendComponent(**base, usage_rounding="up").to_dict()["usage_rounding"] == UP
        assert BackendComponent(**base, usage_rounding="UP").usage_rounding == UP

    def test_an_unknown_value_falls_back_to_nearest_instead_of_stopping_the_agent(
        self, caplog
    ):
        base = {"measured_unit": "TiB-day", "accounting_type": "usage", "label": "Storage"}
        assert BackendComponent(**base, usage_rounding="ceil").usage_rounding == NEAREST
        assert "neither 'nearest' nor 'up'" in caplog.text


class TestStoredMatches:
    def test_nearest_allows_half_a_step_either_way(self):
        exact = Decimal("1.004")
        assert usage_rounding.stored_matches(exact, Decimal("1.00"))
        assert not usage_rounding.stored_matches(exact, Decimal("1.01"))

    def test_up_allows_a_whole_step_above(self):
        exact = Decimal("1.0001")
        assert usage_rounding.stored_matches(exact, Decimal("1.01"), UP)
        assert not usage_rounding.stored_matches(exact, Decimal("1.02"), UP)
        assert not usage_rounding.stored_matches(exact, Decimal("0.99"), UP)


class TestDailySplit:
    def test_rounded_up_days_sum_to_the_month_rounded_up(self):
        days = {f"2026-12-{day:02d}": {"storage": 0.000909} for day in range(1, 32)}
        items = spending_limits.daily_usage_items(days, {"storage": UP})
        total = sum(Decimal(item["amount"]) for item in items)
        assert total == Decimal("0.03")  # 31 x 0.000909 = 0.028179, rounded up
        assert items[0]["amount"] == "0.01"  # the first day already bills

    def test_without_a_setting_days_round_to_nearest(self):
        days = {f"2026-12-{day:02d}": {"storage": 0.000909} for day in range(1, 32)}
        items = spending_limits.daily_usage_items(days)
        assert items[0]["amount"] == "0.00"
        assert sum(Decimal(item["amount"]) for item in items) == Decimal("0.03")


class TestAccrualRoundedUp:
    @staticmethod
    def _passes(level, rounding, hours=24 * 31, every_minutes=30):
        """Drive accrue() as the processor does, writing the rounded figure each pass."""
        start = datetime.datetime(2026, 12, 1, tzinfo=UTC)
        checkpoint = None
        stored = None
        until = start
        exact = Decimal(0)
        while until < start + datetime.timedelta(hours=hours):
            until += datetime.timedelta(minutes=every_minutes)
            accrual = usage_accrual.accrue(
                level=level,
                unit_seconds=DAY,
                stored_total=stored,
                checkpoint=checkpoint,
                start_without_checkpoint=start,
                until=until,
                max_gap_seconds=DAY,
                rounding=rounding,
            )
            exact = accrual.total
            stored = usage_rounding.round_usage(float(accrual.total), rounding)
            checkpoint = usage_accrual.parse_checkpoint(accrual.description)
        return exact, stored

    def test_the_month_is_its_exact_total_rounded_up_once(self, caplog):
        # 1 GB in TiB: 0.000909 TiB a day, 31 days at 30-minute passes.
        exact, stored = self._passes(0.00090949, UP)
        assert stored == 0.03
        # 31 x 0.00090949 = 0.028194; the checkpoint's six decimals add a little
        # over 1488 passes, far less than a step.
        assert Decimal("0.0281") < exact < Decimal("0.0290")
        assert "differs from the accrued total" not in caplog.text

    def test_a_small_resource_bills_from_its_first_pass(self):
        _, stored = self._passes(0.00090949, UP, hours=1)
        assert stored == 0.01

    def test_without_the_window_rounding_up_would_compound(self, caplog):
        """The reason accrue() takes the rounding: read back as an edit, it grows."""
        start = datetime.datetime(2026, 12, 1, tzinfo=UTC)
        checkpoint = usage_accrual.Checkpoint(Decimal("0.000019"), start, Decimal("0.00090949"))
        accrual = usage_accrual.accrue(
            level=0.00090949,
            unit_seconds=DAY,
            stored_total=0.01,  # what rounding up wrote for 0.000019
            checkpoint=checkpoint,
            start_without_checkpoint=start,
            until=start + datetime.timedelta(minutes=30),
            max_gap_seconds=DAY,
        )
        assert accrual.total > Decimal("0.01")  # nearest's window took 0.01 as an edit
        assert "differs from the accrued total" in caplog.text
