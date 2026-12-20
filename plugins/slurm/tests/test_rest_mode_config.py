"""Tests for REST execution mode selection and configuration validation."""

from unittest.mock import patch

import pytest
from pydantic import ValidationError
from waldur_site_agent.backend.exceptions import BackendError

from waldur_site_agent_slurm.backend import SlurmBackend
from waldur_site_agent_slurm.client import SlurmClient
from waldur_site_agent_slurm.rest_client import SlurmRestClient
from waldur_site_agent_slurm.schemas import (
    SlurmBackendSettingsSchema,
    SlurmRestApiConfig,
    UsageTresSource,
)

BASE_SETTINGS = {
    "default_account": "root",
    "customer_prefix": "c_",
    "project_prefix": "p_",
    "allocation_prefix": "a_",
}

REST_API_SETTINGS = {
    "url": "http://localhost:6820",
    "username": "waldur-agent",
    "token_env": "SLURM_JWT",
}


class TestBackendClientSelection:
    def test_default_mode_uses_cli_client(self):
        backend = SlurmBackend(dict(BASE_SETTINGS), {})
        assert isinstance(backend.client, SlurmClient)

    def test_rest_mode_uses_rest_client(self):
        settings = {
            **BASE_SETTINGS,
            "cluster_name": "testcluster",
            "execution_mode": "rest",
            "rest_api": dict(REST_API_SETTINGS),
        }
        backend = SlurmBackend(settings, {})
        assert isinstance(backend.client, SlurmRestClient)
        assert backend.client.cluster_name == "testcluster"

    def test_rest_mode_without_rest_api_raises(self):
        settings = {**BASE_SETTINGS, "cluster_name": "testcluster", "execution_mode": "rest"}
        with pytest.raises(BackendError, match="rest_api settings are missing"):
            SlurmBackend(settings, {})

    def test_rest_mode_without_cluster_name_raises(self):
        settings = {
            **BASE_SETTINGS,
            "execution_mode": "rest",
            "rest_api": dict(REST_API_SETTINGS),
        }
        with pytest.raises(BackendError, match="cluster_name is not set"):
            SlurmBackend(settings, {})

    def test_unknown_execution_mode_raises(self):
        # A typo must not silently degrade to CLI mode (schema validation
        # only catches this when the config loader runs).
        settings = {**BASE_SETTINGS, "execution_mode": "rset"}
        with pytest.raises(BackendError, match="Unknown SLURM execution_mode 'rset'"):
            SlurmBackend(settings, {})

    @pytest.mark.parametrize("execution_mode", ["cli", "rest"])
    def test_usage_tres_source_reaches_the_client(self, execution_mode):
        settings = {
            **BASE_SETTINGS,
            "cluster_name": "testcluster",
            "execution_mode": execution_mode,
            "rest_api": dict(REST_API_SETTINGS),
            "usage_tres_source": "allocated",
        }
        backend = SlurmBackend(settings, {})
        assert backend.client.usage_tres_source is UsageTresSource.ALLOCATED

    @pytest.mark.parametrize("execution_mode", ["cli", "rest"])
    def test_command_timeout_reaches_the_cli_client(self, execution_mode):
        settings = {
            **BASE_SETTINGS,
            "cluster_name": "testcluster",
            "execution_mode": execution_mode,
            "rest_api": dict(REST_API_SETTINGS),
            "command_timeout_seconds": 1800,
        }
        client = SlurmBackend(settings, {}).client
        cli = client._cli if isinstance(client, SlurmRestClient) else client
        assert cli.command_timeout_seconds == 1800

    def test_per_command_timeout_is_passed_through(self):
        client = SlurmClient({})
        with patch.object(client, "execute_command", return_value="") as execute:
            client._execute_command(["show", "account"], timeout=3600)
            assert execute.call_args.kwargs["timeout"] == 3600
            client._execute_command(["show", "account"])
            assert "timeout" not in execute.call_args.kwargs

    def test_command_timeout_defaults_to_the_base_client_value(self):
        assert SlurmBackend(dict(BASE_SETTINGS), {}).client.command_timeout_seconds == 600

    def test_unknown_usage_tres_source_raises(self):
        settings = {**BASE_SETTINGS, "usage_tres_source": "alloc"}
        with pytest.raises(BackendError, match="Unknown SLURM usage_tres_source 'alloc'"):
            SlurmBackend(settings, {})


class TestSchemaValidation:
    def test_cli_mode_needs_no_rest_settings(self):
        schema = SlurmBackendSettingsSchema(**BASE_SETTINGS)
        assert schema.execution_mode == "cli"
        assert schema.rest_api is None
        assert schema.usage_tres_source is UsageTresSource.REQUESTED

    def test_valid_rest_configuration(self):
        schema = SlurmBackendSettingsSchema(
            **BASE_SETTINGS,
            cluster_name="testcluster",
            execution_mode="rest",
            rest_api=REST_API_SETTINGS,
        )
        assert schema.rest_api.url == "http://localhost:6820"
        assert schema.rest_api.api_version == "v0.0.43"

    def test_rest_mode_requires_rest_api(self):
        with pytest.raises(ValidationError, match="rest_api settings are missing"):
            SlurmBackendSettingsSchema(
                **BASE_SETTINGS, cluster_name="testcluster", execution_mode="rest"
            )

    def test_rest_mode_requires_cluster_name(self):
        with pytest.raises(ValidationError, match="cluster_name is not set"):
            SlurmBackendSettingsSchema(
                **BASE_SETTINGS, execution_mode="rest", rest_api=REST_API_SETTINGS
            )

    def test_rest_api_requires_token_source(self):
        with pytest.raises(ValidationError, match="token_file or token_env"):
            SlurmRestApiConfig(url="http://localhost:6820", username="waldur-agent")

    def test_invalid_usage_tres_source_rejected(self):
        with pytest.raises(ValidationError):
            SlurmBackendSettingsSchema(**BASE_SETTINGS, usage_tres_source="billing")

    @pytest.mark.parametrize("value", [0, -5])
    def test_non_positive_command_timeout_rejected(self, value):
        with pytest.raises(ValidationError):
            SlurmBackendSettingsSchema(**BASE_SETTINGS, command_timeout_seconds=value)

    def test_invalid_execution_mode_rejected(self):
        with pytest.raises(ValidationError):
            SlurmBackendSettingsSchema(**BASE_SETTINGS, execution_mode="ssh")
