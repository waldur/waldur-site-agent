"""Tests for BaseClient.execute_command() error surfacing."""

import subprocess
import sys
from unittest.mock import patch

import pytest

from waldur_site_agent.backend.clients import BaseClient
from waldur_site_agent.backend.exceptions import BackendError
from waldur_site_agent.common import healthz

RUN = "waldur_site_agent.backend.clients.run_with_heartbeat"


class TestExecuteCommandErrorLogging:
    """execute_command must surface the backend's own error text, not just the exit code."""

    def test_backend_error_message_contains_command_output(self):
        client = BaseClient()
        error = subprocess.CalledProcessError(
            returncode=1,
            cmd=["sacctmgr", "modify", "account"],
            output="sacctmgr: error: Parent account 'p-test990' doesn't exist\n",
        )
        with patch(RUN, side_effect=error):
            with pytest.raises(BackendError) as exc_info:
                client.execute_command(["sacctmgr", "modify", "account"])

        assert "Parent account 'p-test990' doesn't exist" in str(exc_info.value)

    def test_logs_actual_command_output_not_just_exit_status(self):
        client = BaseClient()
        error = subprocess.CalledProcessError(
            returncode=1,
            cmd=["sacctmgr", "modify", "account"],
            output="sacctmgr: error: Parent account 'p-test990' doesn't exist\n",
        )
        with patch(RUN, side_effect=error):
            with patch("waldur_site_agent.backend.clients.logger") as mock_logger:
                with pytest.raises(BackendError):
                    client.execute_command(["sacctmgr", "modify", "account"])

        # The log call must carry the real sacctmgr output, not just "%s" the
        # command — otherwise the operator only ever sees "exit status 1".
        logged_args = mock_logger.exception.call_args.args
        assert any("Parent account 'p-test990' doesn't exist" in str(arg) for arg in logged_args)

    def test_silent_suppresses_logging_but_still_raises_with_output(self):
        client = BaseClient()
        error = subprocess.CalledProcessError(
            returncode=1, cmd=["sacctmgr"], output="some backend error\n"
        )
        with patch(RUN, side_effect=error):
            with patch("waldur_site_agent.backend.clients.logger") as mock_logger:
                with pytest.raises(BackendError) as exc_info:
                    client.execute_command(["sacctmgr"], silent=True)

        mock_logger.exception.assert_not_called()
        assert "some backend error" in str(exc_info.value)


class TestExecuteCommandTimeout:
    """A command that hangs must end, and surface as a BackendError."""

    def test_default_timeout_is_passed_to_subprocess(self):
        client = BaseClient()
        with patch(RUN, return_value="ok") as run:
            client.execute_command(["sacctmgr", "show", "account"])

        assert run.call_args.args[1] == BaseClient.command_timeout_seconds

    def test_per_call_and_per_class_timeouts_override_the_default(self):
        class SlowClient(BaseClient):
            command_timeout_seconds = 3600

        with patch(RUN, return_value="ok") as run:
            SlowClient().execute_command(["sacct"])
            assert run.call_args.args[1] == 3600
            SlowClient().execute_command(["sacct"], timeout=5)
            assert run.call_args.args[1] == 5

    def test_timeout_raises_backend_error(self):
        client = BaseClient()
        error = subprocess.TimeoutExpired(cmd=["sacctmgr"], timeout=600)
        with patch(RUN, side_effect=error):
            with patch("waldur_site_agent.backend.clients.logger") as mock_logger:
                with pytest.raises(BackendError, match="did not finish within 600 seconds"):
                    client.execute_command(["sacctmgr"])

        mock_logger.error.assert_called_once()

    def test_timeout_with_silent_does_not_log(self):
        client = BaseClient()
        error = subprocess.TimeoutExpired(cmd=["sacctmgr"], timeout=600)
        with patch(RUN, side_effect=error):
            with patch("waldur_site_agent.backend.clients.logger") as mock_logger:
                with pytest.raises(BackendError):
                    client.execute_command(["sacctmgr"], silent=True)

        mock_logger.error.assert_not_called()

    def test_hung_process_is_stopped(self):
        """A real process that outlives the timeout is killed, not waited for."""
        client = BaseClient()
        with pytest.raises(BackendError, match="did not finish"):
            client.execute_command([sys.executable, "-c", "import time; time.sleep(30)"], timeout=0.5)


class TestExecuteCommandRealProcess:
    """execute_command against real processes, through run_with_heartbeat."""

    def test_returns_stdout_with_stderr_merged(self):
        script = "import sys; print('out'); print('err', file=sys.stderr)"
        output = BaseClient().execute_command([sys.executable, "-c", script])
        assert "out" in output
        assert "err" in output

    def test_failure_carries_the_merged_output(self):
        script = "import sys; print('no such account', file=sys.stderr); sys.exit(1)"
        with pytest.raises(BackendError, match="no such account"):
            BaseClient().execute_command([sys.executable, "-c", script], silent=True)

    def test_missing_binary_is_a_backend_error(self):
        with pytest.raises(BackendError, match="Command not found"):
            BaseClient().execute_command(["/nonexistent/sacctmgr"], silent=True)

    def test_heartbeat_is_touched_while_a_slow_command_runs(self, tmp_path, monkeypatch):
        """A command slower than the liveness window must not get the pod restarted."""
        monkeypatch.setenv(healthz.HEARTBEAT_PATH_ENV, str(tmp_path / "heartbeat"))
        monkeypatch.setattr(healthz, "HEARTBEAT_INTERVAL_SECONDS", 0.1)
        with patch.object(healthz, "touch_heartbeat", wraps=healthz.touch_heartbeat) as touch:
            BaseClient().execute_command([sys.executable, "-c", "import time; time.sleep(0.6)"])

        assert touch.call_count >= 3

    def test_unwritable_heartbeat_does_not_fail_the_command(self, tmp_path, monkeypatch):
        monkeypatch.setenv(healthz.HEARTBEAT_PATH_ENV, str(tmp_path / "missing-dir" / "heartbeat"))
        assert BaseClient().execute_command([sys.executable, "-c", "print('ok')"]) == "ok\n"
