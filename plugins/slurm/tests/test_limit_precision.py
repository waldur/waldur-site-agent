"""SLURM holds whole TRES-minutes: fractional limits are floored, loudly.

And what the agent writes back to Waldur after creating a resource is what
SLURM then holds, in Waldur units, so billing follows enforcement.
"""

import datetime
from unittest import mock

from waldur_api_client.types import UNSET
from waldur_site_agent_slurm.backend import SlurmBackend


def _backend(components: dict) -> SlurmBackend:
    with mock.patch("waldur_site_agent_slurm.backend.SlurmClient", autospec=True):
        backend = SlurmBackend({}, components)
    backend.client.list_tres.return_value = []
    return backend


def _resource(limits: dict, created=UNSET, end_date=UNSET) -> mock.MagicMock:
    resource = mock.MagicMock()
    resource.backend_id = "alloc-1"
    resource.limits.to_dict.return_value = limits
    resource.created = created
    resource.end_date = end_date
    return resource


def _component(unit_factor: float, accounting_type: str = "limit", **extra) -> dict:
    return {
        "measured_unit": "Nodes",
        "unit_factor": unit_factor,
        "accounting_type": accounting_type,
        "label": "Node",
        **extra,
    }


def _warnings(caplog) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]


class TestCreationPath:
    def test_fraction_held_whole_is_written_back_unchanged(self, caplog):
        backend = _backend({"node": _component(60000)})
        with caplog.at_level("WARNING"):
            allocation, waldur = backend._collect_resource_limits(_resource({"node": 2.75}))
        assert allocation == {"node": 165000}
        assert waldur == {"node": 2.75}
        assert not _warnings(caplog)

    def test_fraction_slurm_cannot_hold_is_floored_written_back_and_logged(self, caplog):
        backend = _backend({"node": _component(1)})
        with caplog.at_level("WARNING"):
            allocation, waldur = backend._collect_resource_limits(_resource({"node": 2.75}))
        assert allocation == {"node": 2}
        assert waldur == {"node": 2}
        assert isinstance(waldur["node"], int)
        assert any("requested 2.75" in m and "applied 2" in m for m in _warnings(caplog))

    def test_declared_precision_is_not_honoured(self):
        backend = _backend({"node": _component(1, decimal_places=2)})
        allocation, waldur = backend._collect_resource_limits(_resource({"node": 2.75}))
        assert allocation == {"node": 2}
        assert waldur == {"node": 2}

    def test_float_noise_no_longer_loses_a_minute(self):
        backend = _backend({"node": _component(100)})
        allocation, waldur = backend._collect_resource_limits(_resource({"node": 0.29}))
        assert allocation == {"node": 29}
        assert waldur == {"node": 0.29}

    def test_prepaid_floors_per_month_before_multiplying(self):
        backend = _backend({"node": _component(1, accounting_type="one", is_prepaid=True)})
        allocation, waldur = backend._collect_resource_limits(
            _resource(
                {"node": 2.5},
                created=datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc),
                end_date=datetime.date(2026, 5, 1),  # 4 months
            )
        )
        # Waldur bills 2 a month for 4 months; SLURM holds 8, not floor(2.5 * 4) = 10.
        assert waldur == {"node": 2}
        assert allocation == {"node": 8}

    def test_mapping_mode_writes_back_the_order_unchanged(self):
        backend = _backend(
            {"node": _component(1, target_components={"cpu": {"factor": 1.0}})}
        )
        allocation, waldur = backend._collect_resource_limits(_resource({"node": 2.75}))
        assert allocation == {"cpu": 2}
        assert waldur == {"node": 2.75}


class TestUpdatePath:
    def test_passthrough_floors_and_logs(self, caplog):
        backend = _backend({"node": _component(1)})
        with caplog.at_level("WARNING"):
            backend.set_resource_limits("alloc-1", {"node": 2.75})
        backend.client.set_resource_limits.assert_called_once_with("alloc-1", {"node": 2})
        assert any("requested 2.75" in m for m in _warnings(caplog))

    def test_passthrough_ignores_declared_precision(self):
        backend = _backend({"node": _component(1, decimal_places=2)})
        backend.set_resource_limits("alloc-1", {"node": 2.75})
        backend.client.set_resource_limits.assert_called_once_with("alloc-1", {"node": 2})

    def test_mapping_mode_floors_and_logs(self, caplog):
        backend = _backend(
            {"node": _component(1, target_components={"cpu": {"factor": 1.0}})}
        )
        with mock.patch.object(backend, "_write_allocation_limits") as write:
            with caplog.at_level("WARNING"):
                backend.set_resource_limits("alloc-1", {"node": 2.75})
        write.assert_called_once_with("alloc-1", {"cpu": 2})
        assert any("requested 2.75" in m for m in _warnings(caplog))


class TestReadBack:
    """The limits sync writes these to Waldur every cycle: they must not floor."""

    def test_fraction_held_whole_reads_back_as_written_at_creation(self):
        backend = _backend({"node": _component(60000)})
        backend.client.get_resource_limits.return_value = {"node": 165000}
        assert backend.get_resource_limits("alloc-1") == {"node": 2.75}

    def test_whole_value_reads_back_as_int(self):
        backend = _backend({"node": _component(60000)})
        backend.client.get_resource_limits.return_value = {"node": 120000}
        limits = backend.get_resource_limits("alloc-1")
        assert limits == {"node": 2}
        assert isinstance(limits["node"], int)

    def test_float_noise_is_dropped(self):
        backend = _backend({"node": _component(100)})
        backend.client.get_resource_limits.return_value = {"node": 29}
        assert backend.get_resource_limits("alloc-1") == {"node": 0.29}

    def test_unknown_tres_is_ignored(self):
        backend = _backend({"node": _component(1)})
        backend.client.get_resource_limits.return_value = {"node": 2, "billing": 7}
        assert backend.get_resource_limits("alloc-1") == {"node": 2}


class TestQosPath:
    def test_qos_limits_floor_and_log(self, caplog):
        backend = _backend({"node": _component(1)})
        with (
            mock.patch.object(backend, "_qos_apply_limits", return_value=True),
            mock.patch.object(backend, "_write_allocation_limits") as write,
            caplog.at_level("WARNING"),
        ):
            backend.set_resource_limits("alloc-1", {"node": 2.75})
        write.assert_called_once_with("alloc-1", {"node": 2})
        backend.client.set_resource_limits.assert_not_called()
        assert any("requested 2.75" in m for m in _warnings(caplog))


class TestUsageBasedWriteBack:
    def test_configured_fraction_is_written_back_as_read_back(self):
        backend = _backend({"cpu": _component(60, accounting_type="usage", limit=10.5)})
        allocation, waldur = backend._collect_resource_limits(_resource({}))
        assert allocation == {"cpu": 630}
        assert waldur == {"cpu": 10.5}
        backend.client.get_resource_limits.return_value = allocation
        assert backend.get_resource_limits("alloc-1") == waldur
