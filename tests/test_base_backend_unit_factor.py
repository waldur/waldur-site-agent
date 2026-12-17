"""Tests for unit_factor conversion in BaseBackend.set_resource_limits."""

from unittest.mock import MagicMock

from waldur_site_agent.backend.backends import BaseBackend


class ConcreteBackend(BaseBackend):
    """Minimal concrete subclass that inherits set_resource_limits unchanged."""

    def ping(self, raise_exception=False):
        return True

    def list_backend_components(self):
        return []

    def list_components(self):
        return []

    def _get_usage_report(self, resource_backend_ids):
        return {}

    def _collect_resource_limits(self, waldur_resource):
        return {}, {}

    def _pre_create_resource(self, *args, **kwargs):
        pass

    def diagnostics(self):
        return {}

    def downscale_resource(self, *args, **kwargs):
        pass

    def get_resource_metadata(self, *args, **kwargs):
        return {}

    def pause_resource(self, *args, **kwargs):
        pass

    def restore_resource(self, *args, **kwargs):
        pass


class TestSetResourceLimitsUnitFactor:
    def _make_backend(self, components):
        backend = ConcreteBackend(
            backend_settings={}, backend_components=components
        )
        backend.client = MagicMock()
        return backend

    def test_limits_multiplied_by_unit_factor(self):
        backend = self._make_backend(
            {"cpu": {"unit_factor": 60}, "mem": {"unit_factor": 1024}}
        )
        backend.set_resource_limits("res-1", {"cpu": 10, "mem": 4})
        backend.client.set_resource_limits.assert_called_once_with(
            "res-1", {"cpu": 600, "mem": 4096}
        )

    def test_unit_factor_defaults_to_one(self):
        backend = self._make_backend({"cpu": {"measured_unit": "cores"}})
        backend.set_resource_limits("res-1", {"cpu": 8})
        backend.client.set_resource_limits.assert_called_once_with(
            "res-1", {"cpu": 8}
        )

    def test_unknown_component_uses_factor_one(self):
        backend = self._make_backend({})
        backend.set_resource_limits("res-1", {"unknown": 5})
        backend.client.set_resource_limits.assert_called_once_with(
            "res-1", {"unknown": 5}
        )

    def test_empty_limits_passed_through(self):
        backend = self._make_backend({"cpu": {"unit_factor": 60}})
        backend.set_resource_limits("res-1", {})
        backend.client.set_resource_limits.assert_called_once_with("res-1", {})


class TestSetResourceLimitsPrecision:
    """A component's ``decimal_places`` decides what survives the conversion."""

    def _make_backend(self, components):
        backend = ConcreteBackend(backend_settings={}, backend_components=components)
        backend.client = MagicMock()
        return backend

    def test_fraction_with_precision_declared_reaches_backend_intact(self, caplog):
        backend = self._make_backend({"storage": {"unit_factor": 1, "decimal_places": 2}})
        with caplog.at_level("WARNING"):
            backend.set_resource_limits("res-1", {"storage": 0.1})
        backend.client.set_resource_limits.assert_called_once_with("res-1", {"storage": 0.1})
        assert not [r for r in caplog.records if r.levelname == "WARNING"]

    def test_fraction_without_declaration_floors_and_warns(self, caplog):
        backend = self._make_backend({"storage": {"unit_factor": 1}})
        with caplog.at_level("WARNING"):
            backend.set_resource_limits("res-1", {"storage": 0.1})
        backend.client.set_resource_limits.assert_called_once_with("res-1", {"storage": 0})
        [record] = [r for r in caplog.records if r.levelname == "WARNING"]
        message = record.getMessage()
        assert "storage" in message
        assert "requested 0.1" in message
        assert "applied 0" in message

    def test_whole_limits_stay_int_and_silent(self, caplog):
        backend = self._make_backend({"cpu": {"unit_factor": 60}})
        with caplog.at_level("WARNING"):
            backend.set_resource_limits("res-1", {"cpu": 0.1})
        sent = backend.client.set_resource_limits.call_args.args[1]
        assert sent == {"cpu": 6}
        assert isinstance(sent["cpu"], int)
        assert not [r for r in caplog.records if r.levelname == "WARNING"]
