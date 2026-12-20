"""Tests for SLURM command construction and flag validation.

Verifies that each SlurmClient method generates the correct command prefix
(flags like --parsable2, --noheader, --immediate) and that invalid flag
combinations are rejected at construction time.
"""

from unittest.mock import patch

import pytest
from waldur_site_agent.backend.exceptions import BackendError
from waldur_site_agent_slurm.client import SlurmClient


class TestFlagValidationGuard:
    """Test that _execute_command rejects invalid flag+command combinations."""

    @pytest.fixture
    def client(self):
        """SlurmClient with mocked base execute_command."""
        client = SlurmClient({}, slurm_bin_path="")
        with patch.object(client, "execute_command", return_value=""):
            yield client

    def test_sacctmgr_with_immediate_allowed(self, client):
        """sacctmgr supports --immediate."""
        client._execute_command(["list", "account"], command_name="sacctmgr", immediate=True)
        assert "--immediate" in client.executed_commands[0]

    def test_sacctmgr_with_parsable_allowed(self, client):
        """sacctmgr supports --parsable2 and --noheader."""
        client._execute_command(["list", "account"], command_name="sacctmgr", parsable=True)
        assert "--parsable2" in client.executed_commands[0]
        assert "--noheader" in client.executed_commands[0]

    def test_sacct_with_immediate_raises(self, client):
        """sacct does NOT support --immediate."""
        with pytest.raises(ValueError, match="--immediate is not supported by sacct"):
            client._execute_command(["--allusers"], command_name="sacct", immediate=True)

    def test_sacct_without_immediate_allowed(self, client):
        """sacct works when immediate=False."""
        client._execute_command(
            ["--allusers"], command_name="sacct", immediate=False, parsable=True
        )
        cmd = client.executed_commands[0]
        assert cmd.startswith("sacct --parsable2 --noheader")
        assert "--immediate" not in cmd

    def test_scancel_with_immediate_raises(self, client):
        """scancel does NOT support --immediate."""
        with pytest.raises(ValueError, match="--immediate is not supported by scancel"):
            client._execute_command(["-A", "acct1"], command_name="scancel", immediate=True)

    def test_scancel_with_parsable_raises(self, client):
        """scancel does NOT support --parsable2/--noheader."""
        with pytest.raises(ValueError, match="--parsable2/--noheader are not supported by scancel"):
            client._execute_command(
                ["-A", "acct1"], command_name="scancel", parsable=True, immediate=False
            )

    def test_scancel_without_flags_allowed(self, client):
        """scancel works when both immediate=False and parsable=False."""
        client._execute_command(
            ["-A", "acct1", "-f"], command_name="scancel", parsable=False, immediate=False
        )
        assert client.executed_commands[0] == "scancel -A acct1 -f"

    def test_id_with_immediate_raises(self, client):
        """id does NOT support --immediate."""
        with pytest.raises(ValueError, match="--immediate is not supported by id"):
            client._execute_command(["-u", "user1"], command_name="id", immediate=True)

    def test_id_with_parsable_raises(self, client):
        """id does NOT support --parsable2/--noheader."""
        with pytest.raises(ValueError, match="--parsable2/--noheader are not supported by id"):
            client._execute_command(
                ["-u", "user1"], command_name="id", parsable=True, immediate=False
            )

    def test_id_without_flags_allowed(self, client):
        """id works when both immediate=False and parsable=False."""
        client._execute_command(["-u", "user1"], command_name="id", parsable=False, immediate=False)
        assert client.executed_commands[0] == "id -u user1"


class TestCommandPrefixByMethod:
    """Verify each public SlurmClient method generates the correct command prefix.

    This documents and enforces the exact flags for every method, preventing
    regressions like the --immediate on sacct bug (fixed in fb75b284).
    """

    @pytest.fixture
    def client(self):
        """SlurmClient with mocked base execute_command returning typical output."""
        client = SlurmClient(
            {"cpu": "TRES_CPU", "gpu": "TRES_GPU", "ram": "TRES_RAM"},
            slurm_bin_path="",
        )
        with patch.object(client, "execute_command", return_value="") as mock_exec:
            yield client, mock_exec

    def _get_command(self, client, index=0):
        """Get the constructed command string at given index."""
        return client.executed_commands[index]

    # --- sacctmgr commands (with --parsable2 --noheader --immediate) ---

    def test_list_resources(self, client):
        """list_resources uses sacctmgr with all standard flags."""
        c, _ = client
        c.list_resources()
        assert self._get_command(c).startswith("sacctmgr --parsable2 --noheader --immediate")

    def test_list_tres(self, client):
        """list_tres uses sacctmgr with all standard flags."""
        c, _ = client
        c.list_tres()
        assert self._get_command(c).startswith("sacctmgr --parsable2 --noheader --immediate")

    def test_get_resource(self, client):
        """get_resource uses sacctmgr with all standard flags."""
        c, _ = client
        c.get_resource("acct1")
        assert self._get_command(c).startswith("sacctmgr --parsable2 --noheader --immediate")

    def test_create_resource(self, client):
        """create_resource uses sacctmgr with all standard flags."""
        c, _ = client
        c.create_resource("acct1", "desc", "org")
        assert self._get_command(c).startswith("sacctmgr --parsable2 --noheader --immediate")

    def test_delete_all_users_from_account(self, client):
        """delete_all_users_from_account uses sacctmgr with all standard flags."""
        c, _ = client
        c.delete_all_users_from_account("acct1")
        assert self._get_command(c).startswith("sacctmgr --parsable2 --noheader --immediate")

    def test_account_has_users(self, client):
        """account_has_users uses sacctmgr with all standard flags."""
        c, _ = client
        c.account_has_users("acct1")
        assert self._get_command(c).startswith("sacctmgr --parsable2 --noheader --immediate")

    def test_delete_resource(self, client):
        """delete_resource uses sacctmgr with all standard flags."""
        c, _ = client
        c.delete_resource("acct1")
        assert self._get_command(c).startswith("sacctmgr --parsable2 --noheader --immediate")

    def test_set_resource_limits(self, client):
        """set_resource_limits uses sacctmgr with all standard flags."""
        c, _ = client
        c.set_resource_limits("acct1", {"cpu": 100})
        assert self._get_command(c).startswith("sacctmgr --parsable2 --noheader --immediate")

    def test_set_resource_user_limits(self, client):
        """set_resource_user_limits uses sacctmgr with all standard flags."""
        c, _ = client
        c.set_resource_user_limits("acct1", "user1", {"cpu": 100})
        # First call is list_tres (sacctmgr), second is modify user (sacctmgr)
        for cmd in c.executed_commands:
            assert cmd.startswith("sacctmgr --parsable2 --noheader --immediate")

    def test_set_account_qos(self, client):
        """set_account_qos uses sacctmgr with all standard flags."""
        c, _ = client
        c.set_account_qos("acct1", "normal")
        cmd = self._get_command(c)
        assert cmd.startswith("sacctmgr --parsable2 --noheader --immediate")
        assert cmd.endswith("modify account acct1 set qos=normal")
        assert "defaultqos" not in cmd

    def test_set_account_qos_with_default_in_one_command(self, client):
        """qos= and defaultqos= go into a single modify so slurmdbd's check passes."""
        c, _ = client
        c.set_account_qos("acct1", "stop", default_qos="stop")
        assert self._get_command(c).endswith("modify account acct1 set qos=stop defaultqos=stop")

    def test_get_current_account_default_qos(self, client):
        c, _ = client
        c.get_current_account_default_qos("acct1")
        cmd = self._get_command(c)
        assert cmd.startswith("sacctmgr --parsable2 --noheader --immediate")
        assert cmd.endswith("list associations format=account,defaultqos where account=acct1")

    def test_get_association(self, client):
        """get_association uses sacctmgr with all standard flags."""
        c, _ = client
        c.get_association("user1", "acct1")
        assert self._get_command(c).startswith("sacctmgr --parsable2 --noheader --immediate")

    def test_create_association(self, client):
        """create_association uses sacctmgr with all standard flags."""
        c, _ = client
        c.create_association("user1", "acct1")
        assert self._get_command(c).startswith("sacctmgr --parsable2 --noheader --immediate")

    def test_delete_association(self, client):
        """delete_association uses sacctmgr with all standard flags."""
        c, _ = client
        c.delete_association("user1", "acct1")
        # The user's associations are listed first; the removal is the last command.
        assert self._get_command(c, -1).startswith("sacctmgr --parsable2 --noheader --immediate")
        assert "remove user where name=user1 and account=acct1" in self._get_command(c, -1)

    def test_delete_default_association_repoints_the_default_first(self, client):
        """slurmdbd refuses to drop a default association while others remain."""
        c, mock_exec = client
        # The listing ignores `where` and carries other users; names come back folded.
        mock_exec.side_effect = [
            "root|root\nuser1|acct1\nuser1|acct2\nother|acct9\n",
            "root|root\nuser1|acct1\n",
            "",
            "",
        ]
        c.delete_association("user1", "Acct1")
        commands = c.executed_commands
        assert "modify user where name=user1 set DefaultAccount=acct2" in commands[-2]
        assert "remove user where name=user1 and account=Acct1" in commands[-1]

    def test_delete_all_users_repoints_a_default_account_first(self, client):
        """The whole-account teardown hits the same slurmdbd restriction."""
        c, mock_exec = client
        mock_exec.side_effect = [
            # list_resource_users(acc1): the account row plus one user row.
            "acc1|\nacc1|user1\n",
            # get_user_default_account(user1)
            "user1|acc1\n",
            # list_user_accounts(user1): it holds another account as well.
            "user1|acc1\nuser1|acc2\n",
            # set_user_default_account(user1, acc2)
            "",
            # the bulk removal
            "",
        ]
        c.delete_all_users_from_account("acc1")
        commands = c.executed_commands
        assert "modify user where name=user1 set DefaultAccount=acc2" in commands[-2]
        assert "remove user where account=acc1" in commands[-1]

    def test_delete_all_users_leaves_an_unrelated_default_alone(self, client):
        c, mock_exec = client
        mock_exec.side_effect = [
            "acc1|\nacc1|user1\n",
            # user1 defaults to another account, so nothing is re-pointed.
            "user1|acc2\n",
            "",
        ]
        c.delete_all_users_from_account("acc1")
        assert not any("DefaultAccount=" in cmd for cmd in c.executed_commands)
        assert "remove user where account=acc1" in c.executed_commands[-1]

    def test_delete_non_default_association_leaves_the_default_alone(self, client):
        c, mock_exec = client
        mock_exec.side_effect = ["user1|acct1\nuser1|acct2\n", "user1|acct1\n", ""]
        c.delete_association("user1", "acct2")
        assert not any("DefaultAccount=" in cmd for cmd in c.executed_commands)
        assert "remove user where name=user1 and account=acct2" in c.executed_commands[-1]

    def test_get_user_default_account_matches_the_row_by_name(self, client):
        """A listing seeded with other users (root first) must not hand back theirs."""
        c, mock_exec = client
        mock_exec.return_value = "root|root\nalice|acct9\nuser1|acct2\n"
        assert c.get_user_default_account("user1") == "acct2"
        assert c.get_user_default_account("nobody") is None
        mock_exec.return_value = "user1|\n"
        assert c.get_user_default_account("user1") is None

    def test_delete_last_association_removes_the_user(self, client):
        c, mock_exec = client
        # Another user's rows in the listing must not count as "remaining".
        mock_exec.side_effect = ["root|root\nuser1|acct1\nother|acct2\n", ""]
        c.delete_association("user1", "acct1")
        assert c.executed_commands[-1].endswith("remove user where name=user1")
        assert not any("account=acct1" in cmd and "remove" in cmd for cmd in c.executed_commands)

    def test_list_resource_users(self, client):
        """list_resource_users uses sacctmgr with all standard flags."""
        c, _ = client
        c.list_resource_users("acct1")
        assert self._get_command(c).startswith("sacctmgr --parsable2 --noheader --immediate")

    def test_get_current_account_qos(self, client):
        """get_current_account_qos uses sacctmgr with all standard flags."""
        c, _ = client
        c.get_current_account_qos("acct1")
        assert self._get_command(c).startswith("sacctmgr --parsable2 --noheader --immediate")

    def test_set_account_fairshare(self, client):
        """set_account_fairshare uses sacctmgr with all standard flags."""
        c, _ = client
        c.set_account_fairshare("acct1", 500)
        assert self._get_command(c).startswith("sacctmgr --parsable2 --noheader --immediate")

    def test_set_account_limits(self, client):
        """set_account_limits uses sacctmgr with all standard flags."""
        c, _ = client
        c.set_account_limits("acct1", "GrpTRESMins", {"billing": 72000})
        assert self._get_command(c).startswith("sacctmgr --parsable2 --noheader --immediate")

    def test_reset_raw_usage(self, client):
        """reset_raw_usage uses sacctmgr with all standard flags."""
        c, _ = client
        c.reset_raw_usage("acct1")
        assert self._get_command(c).startswith("sacctmgr --parsable2 --noheader --immediate")

    def test_set_qos_grp_tres_mins(self, client):
        """set_qos_grp_tres_mins modifies the QoS, not the account."""
        c, _ = client
        c.set_qos_grp_tres_mins("acct1", {"billing": 19854000, "gres/gpu": 300000})
        cmd = self._get_command(c)
        assert cmd.startswith("sacctmgr --parsable2 --noheader --immediate")
        assert "modify qos acct1 set GrpTRESMins=" in cmd
        assert "billing=19854000" in cmd
        assert "gres/gpu=300000" in cmd
        assert "modify account" not in cmd

    def test_get_qos_grp_tres_mins(self, client):
        """get_qos_grp_tres_mins uses show qos without --immediate."""
        c, mock_exec = client
        mock_exec.return_value = "acct1|billing=14428800,gres/gpu=216000\n"
        result = c.get_qos_grp_tres_mins("acct1")
        cmd = self._get_command(c)
        assert cmd.startswith("sacctmgr --parsable2 --noheader")
        assert "--immediate" not in cmd
        assert "show qos acct1" in cmd
        assert result == {"billing": 14428800, "gres/gpu": 216000}

    def test_reset_qos_raw_usage(self, client):
        """reset_qos_raw_usage uses sacctmgr with all standard flags."""
        c, _ = client
        c.reset_qos_raw_usage("acct1")
        cmd = self._get_command(c)
        assert cmd.startswith("sacctmgr --parsable2 --noheader --immediate")
        assert "modify qos acct1 set RawUsage=0" in cmd

    def test_get_account_fairshare_method(self, client):
        """get_account_fairshare uses sacctmgr with all standard flags."""
        c, mock_exec = client
        mock_exec.return_value = "acct1||500\n"
        assert c.get_account_fairshare("acct1") == 500
        cmd = self._get_command(c)
        assert cmd.startswith("sacctmgr --parsable2 --noheader --immediate")
        # Fairshare is an association field: empty without withassoc.
        assert "list account withassoc format=account,user,fairshare" in cmd

    def test_get_account_limits_method(self, client):
        """get_account_limits uses sacctmgr with all standard flags."""
        c, mock_exec = client
        mock_exec.return_value = "acct1||cpu=100|billing=72000|cpu=50|billing=36000\n"
        c.get_account_limits("acct1")
        cmd = self._get_command(c)
        assert cmd.startswith("sacctmgr --parsable2 --noheader --immediate")
        assert "list account withassoc format=account,user,grptres,grptresmin" in cmd

    # --- sacctmgr commands without --immediate ---

    def test_get_resource_limits(self, client):
        """get_resource_limits uses sacctmgr with --parsable2 --noheader but NOT --immediate."""
        c, _ = client
        c.get_resource_limits("acct1")
        cmd = self._get_command(c)
        assert cmd.startswith("sacctmgr --parsable2 --noheader ")
        assert "--immediate" not in cmd

    def test_get_resource_user_limits(self, client):
        """get_resource_user_limits uses sacctmgr with --parsable2 --noheader but NOT --immediate."""
        c, _ = client
        c.get_resource_user_limits("acct1")
        cmd = self._get_command(c)
        assert cmd.startswith("sacctmgr --parsable2 --noheader ")
        assert "--immediate" not in cmd

    # --- sacct commands (--parsable2 --noheader, NO --immediate) ---

    def test_get_usage_report(self, client):
        """get_usage_report uses sacct with --parsable2 --noheader, NO --immediate."""
        c, _ = client
        c.get_usage_report(["acct1"])
        cmd = self._get_command(c)
        assert cmd.startswith("sacct --parsable2 --noheader")
        assert "--immediate" not in cmd

    def test_get_historical_usage_report(self, client):
        """get_historical_usage_report uses sacct with --parsable2 --noheader, NO --immediate."""
        c, _ = client
        c.get_historical_usage_report(["acct1"], 2026, 1)
        cmd = self._get_command(c)
        assert cmd.startswith("sacct --parsable2 --noheader")
        assert "--immediate" not in cmd

    def test_list_active_user_jobs(self, client):
        """list_active_user_jobs uses sacct with --parsable2 --noheader, NO --immediate."""
        c, _ = client
        c.list_active_user_jobs("acct1", "user1")
        cmd = self._get_command(c)
        assert cmd.startswith("sacct --parsable2 --noheader")
        assert "--immediate" not in cmd
        # Jobs only (no <id>.batch steps), and only those still queued or
        # running; COMPLETING is refused by sacct (options.c _supported_state).
        assert " -X " in cmd
        assert "--state=PENDING,RUNNING,SUSPENDED,REQUEUED,RESIZING" in cmd

    # --- scancel commands (NO --parsable2, NO --noheader, NO --immediate) ---

    def test_cancel_active_user_jobs(self, client):
        """cancel_active_user_jobs uses scancel with NO extra flags."""
        c, _ = client
        c.cancel_active_user_jobs("acct1")
        cmd = self._get_command(c)
        assert cmd.startswith("scancel ")
        assert "--parsable2" not in cmd
        assert "--noheader" not in cmd
        assert "--immediate" not in cmd

    def test_cancel_active_user_jobs_with_user(self, client):
        """cancel_active_user_jobs with user still uses scancel with NO extra flags."""
        c, _ = client
        c.cancel_active_user_jobs("acct1", user="user1")
        cmd = self._get_command(c)
        assert cmd.startswith("scancel ")
        assert "--parsable2" not in cmd
        assert "--noheader" not in cmd
        assert "--immediate" not in cmd

    # --- id commands (NO --parsable2, NO --noheader, NO --immediate) ---

    def test_check_user_exists(self, client):
        """check_user_exists uses id with NO extra flags."""
        c, mock_exec = client
        mock_exec.return_value = "1000"
        c.check_user_exists("user1")
        cmd = self._get_command(c)
        assert cmd.startswith("id ")
        assert "--parsable2" not in cmd
        assert "--noheader" not in cmd
        assert "--immediate" not in cmd

    def test_check_user_exists_unknown_user_is_false(self, client):
        from waldur_site_agent.backend.exceptions import BackendError

        c, mock_exec = client
        mock_exec.side_effect = BackendError("id: 'ghost': no such user")
        assert c.check_user_exists("ghost") is False

    def test_check_user_exists_missing_id_binary_is_a_clean_error(self, client):
        """A host without ``id`` used to crash with UnboundLocalError; now a BackendError."""
        from waldur_site_agent.backend.exceptions import BackendError

        c, mock_exec = client
        mock_exec.side_effect = BackendError("Command not found: ['/usr/bin/id', '-u', 'user1']")
        with pytest.raises(BackendError, match="Cannot check whether user user1 exists"):
            c.check_user_exists("user1")


class TestModifyNothingChanged:
    """sacctmgr returns exit-code 1 with 'Nothing modified' when a modify
    command sets values that already match.  This must be treated as a no-op."""

    @pytest.fixture
    def client(self):
        client = SlurmClient({}, slurm_bin_path="")
        return client

    def test_modify_nothing_modified_is_suppressed(self, client):
        """'Nothing modified' on a modify command should not raise."""
        with patch.object(
            client,
            "execute_command",
            side_effect=BackendError("sacctmgr: Request didn't affect anything\n Nothing modified"),
        ):
            result = client.set_resource_limits("acct1", {"node": 0})
        assert result == ""

    def test_modify_real_error_still_raises(self, client):
        """Other errors on a modify command must still propagate."""
        with patch.object(
            client,
            "execute_command",
            side_effect=BackendError("sacctmgr: error: some real error"),
        ):
            with pytest.raises(BackendError, match="some real error"):
                client.set_resource_limits("acct1", {"node": 0})

    def test_non_modify_error_still_raises(self, client):
        """Errors on non-modify commands must propagate regardless of message."""
        with patch.object(
            client,
            "execute_command",
            side_effect=BackendError("Nothing modified"),
        ):
            with pytest.raises(BackendError):
                client.list_resources()


class TestClusterFiltering:
    """Verify cluster=<name> is injected into commands when cluster_name is set."""

    @pytest.fixture
    def client_with_cluster(self):
        """SlurmClient with cluster_name set and mocked execute_command."""
        client = SlurmClient({"cpu": "TRES_CPU"}, slurm_bin_path="", cluster_name="mycluster")
        with patch.object(client, "execute_command", return_value=""):
            yield client

    @pytest.fixture
    def client_without_cluster(self):
        """SlurmClient without cluster_name and mocked execute_command."""
        client = SlurmClient({"cpu": "TRES_CPU"}, slurm_bin_path="")
        with patch.object(client, "execute_command", return_value=""):
            yield client

    # --- sacctmgr account/association commands get cluster= ---

    def test_list_resources_includes_cluster(self, client_with_cluster):
        client_with_cluster.list_resources()
        assert "cluster=mycluster" in client_with_cluster.executed_commands[0]

    def test_get_resource_includes_cluster(self, client_with_cluster):
        client_with_cluster.get_resource("acct1")
        assert "cluster=mycluster" in client_with_cluster.executed_commands[0]

    def test_create_resource_includes_cluster(self, client_with_cluster):
        client_with_cluster.create_resource("acct1", "desc", "org")
        assert "cluster=mycluster" in client_with_cluster.executed_commands[0]

    def test_delete_resource_includes_cluster(self, client_with_cluster):
        client_with_cluster.delete_resource("acct1")
        assert "cluster=mycluster" in client_with_cluster.executed_commands[0]

    def test_create_association_includes_cluster(self, client_with_cluster):
        client_with_cluster.create_association("user1", "acct1")
        assert "cluster=mycluster" in client_with_cluster.executed_commands[0]

    def test_delete_association_includes_cluster(self, client_with_cluster):
        client_with_cluster.delete_association("user1", "acct1")
        assert "cluster=mycluster" in client_with_cluster.executed_commands[-1]

    def test_show_association_includes_cluster(self, client_with_cluster):
        client_with_cluster.account_has_users("acct1")
        assert "cluster=mycluster" in client_with_cluster.executed_commands[0]

    # --- modify commands: cluster= goes before "set" ---

    def test_set_resource_limits_cluster_before_set(self, client_with_cluster):
        client_with_cluster.set_resource_limits("acct1", {"cpu": 100})
        cmd = client_with_cluster.executed_commands[0]
        assert "cluster=mycluster" in cmd
        cluster_pos = cmd.index("cluster=mycluster")
        set_pos = cmd.index(" set ")
        assert cluster_pos < set_pos

    def test_set_account_fairshare_cluster_before_set(self, client_with_cluster):
        client_with_cluster.set_account_fairshare("acct1", 500)
        cmd = client_with_cluster.executed_commands[0]
        assert "cluster=mycluster" in cmd
        cluster_pos = cmd.index("cluster=mycluster")
        set_pos = cmd.index(" set ")
        assert cluster_pos < set_pos

    def test_modify_account_qos_cluster_before_set(self, client_with_cluster):
        client_with_cluster.set_account_qos("acct1", "normal")
        cmd = client_with_cluster.executed_commands[0]
        assert "cluster=mycluster" in cmd
        cluster_pos = cmd.index("cluster=mycluster")
        set_pos = cmd.index(" set ")
        assert cluster_pos < set_pos

    # --- QoS and TRES commands do NOT get cluster= ---

    def test_list_tres_no_cluster(self, client_with_cluster):
        client_with_cluster.list_tres()
        assert "cluster=mycluster" not in client_with_cluster.executed_commands[0]

    def test_qos_exists_no_cluster(self, client_with_cluster):
        client_with_cluster.qos_exists("normal")
        assert "cluster=mycluster" not in client_with_cluster.executed_commands[0]

    def test_create_qos_no_cluster(self, client_with_cluster):
        client_with_cluster.create_qos("normal")
        for cmd in client_with_cluster.executed_commands:
            assert "cluster=mycluster" not in cmd

    def test_delete_qos_no_cluster(self, client_with_cluster):
        client_with_cluster.delete_qos("normal")
        assert "cluster=mycluster" not in client_with_cluster.executed_commands[0]

    # --- sacct/scancel get --cluster= flag ---

    def test_get_usage_report_includes_cluster(self, client_with_cluster):
        client_with_cluster.get_usage_report(["acct1"])
        cmd = client_with_cluster.executed_commands[0]
        assert "--cluster=mycluster" in cmd

    def test_cancel_active_user_jobs_includes_cluster(self, client_with_cluster):
        client_with_cluster.cancel_active_user_jobs("acct1")
        cmd = client_with_cluster.executed_commands[0]
        assert "--cluster=mycluster" in cmd

    def test_list_active_user_jobs_includes_cluster(self, client_with_cluster):
        client_with_cluster.list_active_user_jobs("acct1", "user1")
        cmd = client_with_cluster.executed_commands[0]
        assert "--cluster=mycluster" in cmd

    # --- list_clusters itself does NOT get cluster= ---

    def test_list_clusters_no_cluster_filter(self, client_with_cluster):
        client_with_cluster.list_clusters()
        assert "cluster=mycluster" not in client_with_cluster.executed_commands[0]

    # --- No cluster_name → no injection ---

    def test_no_cluster_name_no_injection(self, client_without_cluster):
        client_without_cluster.list_resources()
        assert "cluster=" not in client_without_cluster.executed_commands[0]

    def test_no_cluster_name_sacct_no_injection(self, client_without_cluster):
        client_without_cluster.get_usage_report(["acct1"])
        assert "--cluster=" not in client_without_cluster.executed_commands[0]


# ---- Emulator integration tests (require slurm-emulator >= 0.3.0) ----

try:
    from emulator.commands.sacctmgr import SacctmgrEmulator
    from emulator.commands.sacct import SacctEmulator
    from emulator.core.database import SlurmDatabase
    from emulator.core.time_engine import TimeEngine

    EMULATOR_AVAILABLE = True
except ImportError:
    EMULATOR_AVAILABLE = False


@pytest.mark.skipif(not EMULATOR_AVAILABLE, reason="slurm-emulator not installed")
class TestClusterFilteringWithEmulator:
    """Integration tests: SlurmClient cluster filtering against the emulator."""

    @pytest.fixture
    def emulator_env(self):
        """Set up emulator with two clusters and a test account."""
        db = SlurmDatabase()
        db.add_cluster("prod")
        te = TimeEngine()
        sacctmgr = SacctmgrEmulator(db, te)
        sacct = SacctEmulator(db, te)

        # Create account on prod cluster
        sacctmgr.handle_command(["add", "account", "testacct", "cluster=prod"])

        def _route_to_emulator(command_parts, silent=False):
            """Route a full command list (with binary prefix) to the emulator."""
            # Determine which emulator to use from the binary name
            binary = command_parts[0].rsplit("/", 1)[-1]
            # Strip the binary prefix; the emulator follows the control flags
            # (--parsable2/--noheader/--immediate) like real SLURM.
            args = list(command_parts[1:])
            if binary == "sacctmgr":
                return sacctmgr.handle_command(args)
            if binary == "sacct":
                return sacct.handle_command(args)
            if binary == "sinfo":
                return "slurm-emulator 0.2.0"
            return ""

        return db, _route_to_emulator

    def test_list_clusters(self, emulator_env):
        """list_clusters returns cluster names from emulator."""
        db, route = emulator_env
        client = SlurmClient({"cpu": "CPU"}, slurm_bin_path="", cluster_name="prod")
        with patch.object(client, "execute_command", side_effect=route):
            clusters = client.list_clusters()
        # Exact set: catches both the regression from gh-12 (filter discards
        # every line → []) and a future bug where a header like "Cluster"
        # sneaks back into the parsed result. Depends on
        # slurm-emulator>=0.5.1, which honors format=cluster.
        assert set(clusters) == {"default", "prod"}

    def test_list_clusters_parses_bare_sacctmgr_output(self):
        # Regression for https://github.com/waldur/waldur-site-agent/issues/12:
        # real `sacctmgr --parsable2 --noheader format=cluster` emits one bare
        # cluster name per line — no `|`. The previous filter
        # `if line.strip() and "|" in line` discarded every line and made
        # diagnostics report "Configured cluster_name not found in SLURM".
        client = SlurmClient({"cpu": "CPU"}, slurm_bin_path="")
        with patch.object(client, "_execute_command", return_value="anansi\nhydra\n"):
            assert client.list_clusters() == ["anansi", "hydra"]

    def test_create_account_on_cluster(self, emulator_env):
        """Creating an account with cluster_name routes to the correct cluster."""
        db, route = emulator_env
        client = SlurmClient({"cpu": "CPU"}, slurm_bin_path="", cluster_name="prod")
        with patch.object(client, "execute_command", side_effect=route):
            client.create_resource("newacct", "desc", "org")
        # Account exists globally
        assert db.get_account("newacct") is not None
        # Association exists on prod cluster
        assoc_key = db._association_key("", "newacct", "prod")
        assert assoc_key in db.associations

    def test_add_user_association_on_cluster(self, emulator_env):
        """Creating a user association routes to the correct cluster."""
        db, route = emulator_env
        client = SlurmClient({"cpu": "CPU"}, slurm_bin_path="", cluster_name="prod")
        with patch.object(client, "execute_command", side_effect=route):
            client.create_association("testuser", "testacct")
        assoc_key = db._association_key("testuser", "testacct", "prod")
        assert assoc_key in db.associations

    def test_cluster_name_validated_in_diagnostics(self, emulator_env):
        """SlurmBackend.diagnostics validates cluster existence."""
        from waldur_site_agent_slurm.backend import SlurmBackend

        _, route = emulator_env
        settings = {
            "default_account": "root",
            "customer_prefix": "c_",
            "project_prefix": "p_",
            "allocation_prefix": "a_",
            "cluster_name": "prod",
        }
        components = {
            "cpu": {
                "limit": 10,
                "measured_unit": "k-Hours",
                "unit_factor": 60000,
                "accounting_type": "usage",
                "label": "CPU",
            }
        }
        backend = SlurmBackend(settings, components)
        with patch.object(backend.client, "execute_command", side_effect=route):
            assert backend.diagnostics() is True

    def test_invalid_cluster_name_fails_diagnostics(self, emulator_env):
        """SlurmBackend.diagnostics fails for non-existent cluster."""
        from waldur_site_agent_slurm.backend import SlurmBackend

        _, route = emulator_env
        settings = {
            "default_account": "root",
            "customer_prefix": "c_",
            "project_prefix": "p_",
            "allocation_prefix": "a_",
            "cluster_name": "nonexistent",
        }
        components = {
            "cpu": {
                "limit": 10,
                "measured_unit": "k-Hours",
                "unit_factor": 60000,
                "accounting_type": "usage",
                "label": "CPU",
            }
        }
        backend = SlurmBackend(settings, components)
        with patch.object(backend.client, "execute_command", side_effect=route):
            assert backend.diagnostics() is False

    def test_create_qos_with_flags(self, emulator_env):
        """create_qos with flags must pass 'set' and 'flags=...' as separate args.

        Regression test for WAL-9816: the flags argument was passed as a single
        string "set flags=DenyOnLimit,NoDecay" instead of two separate elements
        ["set", "flags=DenyOnLimit,NoDecay"], causing sacctmgr to reject it with
        "Unknown option".
        """
        db, route = emulator_env
        client = SlurmClient({"cpu": "CPU"}, slurm_bin_path="")
        with patch.object(client, "execute_command", side_effect=route):
            client.create_qos("test_qos", flags="DenyOnLimit,NoDecay")

        # Verify QOS was actually created in the emulator database
        assert "test_qos" in db.qos_list
        assert db.qos_list["test_qos"].flags == "DenyOnLimit,NoDecay"

    def test_create_qos_with_flags_and_modify(self, emulator_env):
        """create_qos with flags and additional settings works end-to-end."""
        db, route = emulator_env
        client = SlurmClient({"cpu": "CPU"}, slurm_bin_path="")
        with patch.object(client, "execute_command", side_effect=route):
            client.create_qos(
                "full_qos",
                flags="DenyOnLimit,NoDecay",
                grp_tres="cpu=100",
                max_jobs=50,
            )

        assert "full_qos" in db.qos_list
        qos = db.qos_list["full_qos"]
        assert qos.flags == "DenyOnLimit,NoDecay"
        assert qos.grp_tres == "cpu=100"
        assert qos.max_jobs == 50


class TestDescriptionSanitization:
    """Newlines and quotes in descriptions must not break sacctmgr (issue #17)."""

    @pytest.fixture
    def client(self):
        client = SlurmClient({"cpu": "CPU"}, slurm_bin_path="")
        with patch.object(client, "execute_command", return_value=""):
            yield client

    def test_newlines_collapsed_in_create_resource(self, client):
        """A multi-line description is flattened to a single space-joined line."""
        client.create_resource("acct1", "line one\nline two\r\nline three", "org")
        cmd = client.executed_commands[0]
        assert "\n" not in cmd
        assert "\r" not in cmd
        assert 'description="line one line two line three"' in cmd

    def test_parent_name_sanitized_in_create_resource(self, client):
        """A quote in the parent name cannot close parent="..." and add arguments."""
        client.create_resource("acct1", "desc", "org", parent_name='p1" fairshare="999')
        assert 'parent="p1 fairshare=999"' in client.executed_commands[0]

    @pytest.mark.parametrize("bad", ["a,b", 'p1" fairshare="999', "p 1", "p=1", "p'1", ""])
    @pytest.mark.parametrize("method", ["set_account_parent", "add_account_association"])
    def test_unquoted_parent_writes_refuse_unsafe_names(self, client, method, bad):
        """An account name that would split into several sacctmgr values is refused."""
        with pytest.raises(BackendError, match="Invalid SLURM account name"):
            getattr(client, method)("acct1", bad)
        with pytest.raises(BackendError, match="Invalid SLURM account name"):
            getattr(client, method)(bad, "parent1")
        assert client.executed_commands == []

    def test_unquoted_parent_writes_accept_ordinary_names(self, client):
        client.set_account_parent("hpc_acct-1", "p_proj.2")
        client.add_account_association("hpc_acct-1", "p_proj.2")
        assert len(client.executed_commands) == 2

    def test_quotes_and_whitespace_stripped(self, client):
        """Quotes are removed and whitespace runs collapsed."""
        assert client._sanitize_sacctmgr_value('a "quote"\t and\n\n newlines') == "a quote and newlines"

    def test_parse_account_tolerates_truncated_line(self, client):
        """A record split by a stored newline must not raise IndexError."""
        resource = client._parse_account("2026_084|2026_084: gpu-accelerated integration of")
        assert resource.name == "2026_084"
        assert resource.organization == ""

    def test_get_resource_survives_newline_corrupted_account(self):
        """get_resource returns a resource instead of crashing on a broken record."""
        client = SlurmClient({"cpu": "CPU"}, slurm_bin_path="")
        broken = "2026_084|2026_084: gpu-accelerated integration of\ntranscriptomics data|2026_084"
        with patch.object(client, "execute_command", return_value=broken):
            resource = client.get_resource("2026_084")
        assert resource is not None
        assert resource.name == "2026_084"
