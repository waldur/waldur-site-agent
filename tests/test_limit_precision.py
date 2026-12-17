"""Tests for fitting a limit to the precision a backend can hold."""

import pytest

from waldur_site_agent.common.limit_precision import fit_limit, held_in_waldur_units


def _warnings(caplog):
    return [r for r in caplog.records if r.levelname == "WARNING"]


class TestFitLimit:
    def test_default_precision_floors_to_int(self, caplog):
        with caplog.at_level("WARNING"):
            assert fit_limit("node", 2.75) == 2
        assert len(_warnings(caplog)) == 1

    def test_floors_never_rounds_up(self):
        assert fit_limit("storage", 0.129, 2) == 0.12
        assert fit_limit("node", 2.99) == 2

    def test_float_noise_is_not_a_loss(self, caplog):
        # 0.29 * 100 is 28.999999999999996; int() made that 28.
        with caplog.at_level("WARNING"):
            assert fit_limit("cpu", 0.29 * 100) == 29
            assert fit_limit("storage", 0.1 + 0.2, 1) == 0.3
        assert not _warnings(caplog)

    @pytest.mark.parametrize(("value", "places"), [(5, 0), (5.0, 0), (0.25, 2), (3, 4)])
    def test_representable_value_is_kept_silently(self, caplog, value, places):
        with caplog.at_level("WARNING"):
            assert fit_limit("c", value, places) == value
        assert not _warnings(caplog)

    def test_type_follows_precision(self):
        assert isinstance(fit_limit("c", 5.0), int)
        assert isinstance(fit_limit("c", 5.0, 2), float)

    def test_negative_sentinel_survives(self):
        assert fit_limit("c", -1) == -1

    def test_warning_names_component_and_values(self, caplog):
        with caplog.at_level("WARNING"):
            fit_limit("storage", 0.125, 2)
        [record] = _warnings(caplog)
        message = record.getMessage()
        assert "storage" in message
        assert "2 decimal place(s)" in message
        assert "requested 0.125" in message
        assert "applied 0.12" in message


class TestHeldInWaldurUnits:
    def test_whole_result_is_int(self):
        result = held_in_waldur_units(120000, 60000)
        assert result == 2
        assert isinstance(result, int)

    def test_fraction_survives(self):
        assert held_in_waldur_units(165000, 60000) == 2.75

    def test_noise_is_dropped(self):
        assert held_in_waldur_units(29, 100) == 0.29
