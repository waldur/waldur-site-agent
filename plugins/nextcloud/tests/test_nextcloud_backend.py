"""Tests for NextcloudBackend."""

from unittest.mock import Mock, patch

import httpx
import pytest
from waldur_api_client.models.offering_user_state import OfferingUserState
from waldur_api_client.models.resource import Resource as WaldurResource
from waldur_api_client.types import UNSET
from waldur_site_agent.backend.exceptions import BackendError, DuplicateResourceError

from waldur_site_agent_nextcloud.backend import NextcloudBackend
from waldur_site_agent_nextcloud.client import NextcloudClient, _gib_to_bytes
from waldur_site_agent_nextcloud.exceptions import (
    NextcloudAPIError,
    NextcloudGroupError,
    NextcloudGroupFolderError,
)

RESOURCE_UUID = "aaaabbbb-cccc-dddd-eeee-ffffaaaabbbb"
GROUP_ID = f"waldur-{RESOURCE_UUID}"


@pytest.fixture
def nextcloud_settings():
    return {
        "nextcloud_url": "https://nextcloud.example.com",
        "admin_username": "admin",
        "admin_password": "secret",
        "group_prefix": "waldur-",
        "default_storage_quota_gb": 25,
    }


@pytest.fixture
def nextcloud_components():
    return {
        "storage": {
            "measured_unit": "GB",
            "accounting_type": "limit",
            "label": "Storage",
            "unit_factor": 1,
        }
    }


@pytest.fixture
def nextcloud_backend(nextcloud_settings, nextcloud_components):
    with patch("waldur_site_agent_nextcloud.backend.NextcloudClient"):
        backend = NextcloudBackend(nextcloud_settings, nextcloud_components)
    backend.client = Mock(spec=NextcloudClient)
    return backend


PROVIDER = {
    "id": 3,
    "identifier": "keycloak",
    "settings": {"uniqueUid": False, "mappingUid": "preferred_username"},
}


@pytest.fixture
def preprov_backend(nextcloud_settings, nextcloud_components):
    nextcloud_settings["preprovision_users"] = True
    nextcloud_settings["oidc_provider_id"] = 3
    with patch("waldur_site_agent_nextcloud.backend.NextcloudClient"):
        backend = NextcloudBackend(nextcloud_settings, nextcloud_components)
    backend.client = Mock(spec=NextcloudClient)
    backend.client.get_oidc_provider.return_value = PROVIDER
    backend.client.create_user.side_effect = lambda username, *args, **kwargs: username
    return backend


def _member(waldur_username, offering_username, state=OfferingUserState.OK, **kwargs):
    member = Mock()
    member.username = waldur_username
    member.offering_user_username = offering_username
    member.offering_user_state = state
    member.email = kwargs.get("email")
    member.full_name = kwargs.get("full_name")
    return member


@pytest.fixture
def waldur_resource():
    resource = Mock(spec=WaldurResource)
    resource.uuid = RESOURCE_UUID
    resource.name = "My Storage"
    resource.project_name = "My Project"
    resource.backend_id = "7"
    resource.limits = {"storage": 40}
    return resource


# ------------------------------------------------------------------
# Initialisation
# ------------------------------------------------------------------

class TestInit:
    def test_valid_init(self, nextcloud_settings, nextcloud_components):
        with patch("waldur_site_agent_nextcloud.backend.NextcloudClient"):
            backend = NextcloudBackend(nextcloud_settings, nextcloud_components)
        assert backend.backend_type == "nextcloud"
        assert backend.group_prefix == "waldur-"
        assert backend.default_storage_quota_gb == 25
        assert backend.supports_decreasing_usage is True
        assert not hasattr(backend, "user_resolve_method")
        assert backend.allow_resharing is False

    def test_allow_resharing_configurable(self, nextcloud_settings, nextcloud_components):
        nextcloud_settings["allow_resharing"] = True
        with patch("waldur_site_agent_nextcloud.backend.NextcloudClient"):
            backend = NextcloudBackend(nextcloud_settings, nextcloud_components)
        assert backend.allow_resharing is True

    def test_missing_required_setting(self, nextcloud_components):
        with pytest.raises(ValueError, match="Missing required"):
            NextcloudBackend({"nextcloud_url": "https://x"}, nextcloud_components)

    def test_missing_storage_component(self, nextcloud_settings):
        with pytest.raises(ValueError, match="'storage' component"):
            NextcloudBackend(nextcloud_settings, {})

    def test_wrong_accounting_type(self, nextcloud_settings):
        with pytest.raises(ValueError, match="accounting_type='limit'"):
            NextcloudBackend(
                nextcloud_settings,
                {"storage": {"accounting_type": "usage"}},
            )


# ------------------------------------------------------------------
# ping / diagnostics
# ------------------------------------------------------------------

class TestPing:
    def test_ping_success(self, nextcloud_backend):
        nextcloud_backend.client.ping.return_value = True
        assert nextcloud_backend.ping() is True
        nextcloud_backend.client.ping.assert_called_once()

    def test_ping_failure(self, nextcloud_backend):
        nextcloud_backend.client.ping.return_value = False
        assert nextcloud_backend.ping() is False

    def test_ping_exception_returns_false(self, nextcloud_backend):
        nextcloud_backend.client.ping.side_effect = Exception("timeout")
        assert nextcloud_backend.ping() is False

    def test_ping_raise_exception(self, nextcloud_backend):
        nextcloud_backend.client.ping.side_effect = Exception("timeout")
        with pytest.raises(Exception):
            nextcloud_backend.ping(raise_exception=True)

    def test_diagnostics_returns_ping_result(self, nextcloud_backend):
        nextcloud_backend.client.ping.return_value = True
        nextcloud_backend.client.list_group_folders.return_value = []
        assert nextcloud_backend.diagnostics() is True


# ------------------------------------------------------------------
# list_components
# ------------------------------------------------------------------

def test_list_components(nextcloud_backend):
    assert nextcloud_backend.list_components() == ["storage"]


# ------------------------------------------------------------------
# create_resource
# ------------------------------------------------------------------

class TestCreateResource:
    def test_creates_group_folder_with_quota(self, nextcloud_backend, waldur_resource):
        nextcloud_backend.client.create_group_folder.return_value = 7

        result = nextcloud_backend.create_resource(waldur_resource)

        assert result.backend_id == "7"
        nextcloud_backend.client.create_group.assert_called_once_with(GROUP_ID)
        nextcloud_backend.client.create_group_folder.assert_called_once_with(
            f"My Project/My Storage-{RESOURCE_UUID[:8]}"
        )
        nextcloud_backend.client.add_group_to_folder.assert_called_once_with(7, GROUP_ID)
        nextcloud_backend.client.set_folder_quota.assert_called_once_with(
            7, _gib_to_bytes(40)
        )
        # Resharing is disabled by default
        nextcloud_backend.client.set_group_permissions.assert_called_once_with(7, GROUP_ID, 15)

    def test_uses_default_quota_when_no_limits(self, nextcloud_backend, waldur_resource):
        waldur_resource.limits = None
        nextcloud_backend.client.create_group_folder.return_value = 8

        nextcloud_backend.create_resource(waldur_resource)

        nextcloud_backend.client.set_folder_quota.assert_called_once_with(
            8, _gib_to_bytes(25)
        )

    def test_mount_point_without_project_name(self, nextcloud_backend, waldur_resource):
        waldur_resource.project_name = ""
        nextcloud_backend.client.create_group_folder.return_value = 9

        nextcloud_backend.create_resource(waldur_resource)

        nextcloud_backend.client.create_group_folder.assert_called_once_with(
            f"My Storage-{RESOURCE_UUID[:8]}"
        )

    def test_sanitizes_forbidden_chars_in_mount_point(self, nextcloud_backend, waldur_resource):
        waldur_resource.project_name = "My:Project*"
        waldur_resource.name = 'Storage<Drive>"x"'
        nextcloud_backend.client.create_group_folder.return_value = 13

        nextcloud_backend.create_resource(waldur_resource)

        arg = nextcloud_backend.client.create_group_folder.call_args[0][0]
        assert ":" not in arg
        assert "*" not in arg
        assert "<" not in arg
        assert ">" not in arg
        assert '"' not in arg

    def test_allows_resharing_when_configured(self, nextcloud_backend, waldur_resource):
        nextcloud_backend.allow_resharing = True
        nextcloud_backend.client.create_group_folder.return_value = 7

        nextcloud_backend.create_resource(waldur_resource)

        nextcloud_backend.client.set_group_permissions.assert_not_called()

    def test_recovers_from_orphaned_folder(self, nextcloud_backend, waldur_resource):
        nextcloud_backend.client.create_group_folder.side_effect = NextcloudGroupFolderError(
            "duplicate"
        )
        nextcloud_backend.client.list_group_folders.return_value = [
            {"id": 12, "mount_point": f"My Project/My Storage-{RESOURCE_UUID[:8]}", "groups": {}}
        ]

        result = nextcloud_backend.create_resource(waldur_resource)

        assert result.backend_id == "12"
        nextcloud_backend.client.add_group_to_folder.assert_called_once_with(12, GROUP_ID)

    def test_raises_when_no_orphan_found(self, nextcloud_backend, waldur_resource):
        nextcloud_backend.client.create_group_folder.side_effect = NextcloudGroupFolderError(
            "fatal"
        )
        nextcloud_backend.client.list_group_folders.return_value = []

        with pytest.raises(Exception):
            nextcloud_backend.create_resource(waldur_resource)


    def test_team_at_creation_is_pre_provisioned(self, preprov_backend, waldur_resource):
        preprov_backend.client.create_group_folder.return_value = 7
        member = _member("dave@waldur", "dave", email="dave@example.org", full_name="Dave D")

        preprov_backend.create_resource(waldur_resource, {"team": [member]})

        preprov_backend.client.create_user.assert_called_once_with(
            "dave", 3, email="dave@example.org", display_name="Dave D"
        )
        preprov_backend.client.add_user_to_group.assert_called_once_with("dave", GROUP_ID)

    def test_team_at_creation_without_preprovision(self, nextcloud_backend, waldur_resource):
        nextcloud_backend.client.create_group_folder.return_value = 7

        nextcloud_backend.create_resource(waldur_resource, {"team": [_member("dave@w", "dave")]})

        nextcloud_backend.client.create_user.assert_not_called()
        nextcloud_backend.client.add_user_to_group.assert_called_once_with("dave", GROUP_ID)

    @pytest.mark.parametrize(
        ("offering_username", "state"),
        [
            (None, None),
            ("", OfferingUserState.OK),
            ("dave", OfferingUserState.CREATING),
            ("dave", OfferingUserState.REQUESTED),
        ],
    )
    def test_team_at_creation_skips_members_without_ok_offering_user(
        self, preprov_backend, waldur_resource, offering_username, state
    ):
        """Waldur usernames are never sent: they need not be the Nextcloud uid."""
        preprov_backend.client.create_group_folder.return_value = 7
        member = _member("dave@waldur", offering_username, state)

        preprov_backend.create_resource(waldur_resource, {"team": [member]})

        preprov_backend.client.create_user.assert_not_called()
        preprov_backend.client.add_user_to_group.assert_not_called()


# ------------------------------------------------------------------
# create_resource_with_id
# ------------------------------------------------------------------

class TestCreateResourceWithId:
    def test_raises_duplicate_when_folder_exists_with_group(
        self, nextcloud_backend, waldur_resource
    ):
        nextcloud_backend.client.get_group_folder.return_value = {
            "groups": {GROUP_ID: 31}
        }
        with pytest.raises(DuplicateResourceError):
            nextcloud_backend.create_resource_with_id(waldur_resource, "7")

    def test_raises_duplicate_when_group_linked_to_different_folder(
        self, nextcloud_backend, waldur_resource
    ):
        nextcloud_backend.client.get_group_folder.side_effect = NextcloudGroupFolderError("gone")
        nextcloud_backend.client.group_exists.return_value = True
        nextcloud_backend.client.list_group_folders.return_value = [
            {"groups": {GROUP_ID: 31}}
        ]
        with pytest.raises(DuplicateResourceError):
            nextcloud_backend.create_resource_with_id(waldur_resource, "7")

    def test_orphan_recovery_creates_new_folder(self, nextcloud_backend, waldur_resource):
        nextcloud_backend.client.get_group_folder.side_effect = NextcloudGroupFolderError("gone")
        nextcloud_backend.client.group_exists.return_value = True
        nextcloud_backend.client.list_group_folders.return_value = []
        nextcloud_backend.client.create_group_folder.return_value = 10
        nextcloud_backend.post_create_resource = Mock()

        result = nextcloud_backend.create_resource_with_id(waldur_resource, "7")

        assert result.backend_id == "10"
        nextcloud_backend.post_create_resource.assert_called_once()

    def test_fresh_creation_when_nothing_exists(self, nextcloud_backend, waldur_resource):
        nextcloud_backend.client.get_group_folder.side_effect = NextcloudGroupFolderError("gone")
        nextcloud_backend.client.group_exists.return_value = False
        nextcloud_backend.client.create_group_folder.return_value = 11
        nextcloud_backend.post_create_resource = Mock()

        result = nextcloud_backend.create_resource_with_id(waldur_resource, "7")

        assert result.backend_id == "11"


# ------------------------------------------------------------------
# delete_resource
# ------------------------------------------------------------------

class TestDeleteResource:
    def test_deletes_folder_and_group(self, nextcloud_backend, waldur_resource):
        nextcloud_backend.delete_resource(waldur_resource)
        nextcloud_backend.client.delete_group_folder.assert_called_once_with(7)
        nextcloud_backend.client.delete_group.assert_called_once_with(GROUP_ID)

    def test_skips_when_backend_id_empty(self, nextcloud_backend, waldur_resource):
        waldur_resource.backend_id = ""
        nextcloud_backend.delete_resource(waldur_resource)
        nextcloud_backend.client.delete_group_folder.assert_not_called()


# ------------------------------------------------------------------
# _pull_backend_resource
# ------------------------------------------------------------------

class TestPullBackendResource:
    def test_returns_info_when_folder_found(self, nextcloud_backend):
        nextcloud_backend.client.get_group_folder.return_value = {
            "quota": _gib_to_bytes(40),
            "size": _gib_to_bytes(3),
            "groups": {},
        }
        nextcloud_backend.client.list_group_members.return_value = []
        result = nextcloud_backend._pull_backend_resource("7")
        assert result is not None
        assert result.backend_id == "7"
        assert result.limits == {"storage": 40.0}
        assert result.usage["TOTAL_ACCOUNT_USAGE"]["storage"] == 3.0
        assert result.users == []

    def test_returns_users_from_group_members(self, nextcloud_backend):
        nextcloud_backend.client.get_group_folder.return_value = {
            "quota": _gib_to_bytes(40),
            "size": 0,
            "groups": {GROUP_ID: 15, "other-group": 31},
        }
        nextcloud_backend.client.list_group_members.side_effect = [
            ["alice", "bob"],
            ["charlie"],
        ]
        result = nextcloud_backend._pull_backend_resource("7")
        assert set(result.users) == {"alice", "bob", "charlie"}
        assert nextcloud_backend.client.list_group_members.call_count == 2

    def test_returns_none_when_not_found(self, nextcloud_backend):
        nextcloud_backend.client.get_group_folder.side_effect = NextcloudGroupFolderError("not found")
        assert nextcloud_backend._pull_backend_resource("99") is None


# ------------------------------------------------------------------
# _get_usage_report
# ------------------------------------------------------------------

class TestUsageReport:
    def test_returns_usage_in_gb(self, nextcloud_backend):
        nextcloud_backend.client.get_folder_usage.return_value = _gib_to_bytes(5)
        result = nextcloud_backend._get_usage_report(["7"])
        assert result["7"]["TOTAL_ACCOUNT_USAGE"]["storage"] == 5.0

    def test_omits_resource_on_error(self, nextcloud_backend):
        nextcloud_backend.client.get_folder_usage.side_effect = Exception("error")
        result = nextcloud_backend._get_usage_report(["7"])
        assert "7" not in result

    def test_handles_multiple_folders(self, nextcloud_backend):
        nextcloud_backend.client.get_folder_usage.side_effect = [
            _gib_to_bytes(2),
            _gib_to_bytes(10),
        ]
        result = nextcloud_backend._get_usage_report(["7", "8"])
        assert result["7"]["TOTAL_ACCOUNT_USAGE"]["storage"] == 2.0
        assert result["8"]["TOTAL_ACCOUNT_USAGE"]["storage"] == 10.0

    def test_omits_resource_when_nextcloud_is_unreachable(
        self, nextcloud_settings, nextcloud_components
    ):
        """A transient Nextcloud failure must not be reported as zero usage.

        The other tests in this class mock the client, so they never exercise
        the real error path.  This one wires up a real NextcloudClient with a
        failing transport: if usage lookup silently degrades to 0, we would
        overwrite the month's real usage with 0 GiB, and the anomaly guard
        cannot catch it because supports_decreasing_usage is True.
        """
        with patch("waldur_site_agent_nextcloud.backend.NextcloudClient"):
            backend = NextcloudBackend(nextcloud_settings, nextcloud_components)
        backend.client = NextcloudClient(
            nextcloud_url=nextcloud_settings["nextcloud_url"],
            admin_username=nextcloud_settings["admin_username"],
            admin_password=nextcloud_settings["admin_password"],
        )
        backend.client.session = Mock()
        backend.client.session.request.side_effect = httpx.ConnectError("connection refused")

        result = backend._get_usage_report(["7"])

        assert result == {}, "folder must be omitted, not reported as 0 usage"


# ------------------------------------------------------------------
# Limits
# ------------------------------------------------------------------

class TestResourceLimits:
    def test_collect_limits_from_waldur_resource(self, nextcloud_backend, waldur_resource):
        backend_limits, waldur_limits = nextcloud_backend._collect_resource_limits(
            waldur_resource
        )
        assert backend_limits == {"storage": 40}
        assert waldur_limits == {"storage": 40}

    def test_collect_limits_uses_default_when_none(self, nextcloud_backend, waldur_resource):
        waldur_resource.limits = None
        backend_limits, _ = nextcloud_backend._collect_resource_limits(waldur_resource)
        assert backend_limits == {"storage": 25}

    def test_set_resource_limits(self, nextcloud_backend):
        nextcloud_backend.set_resource_limits("7", {"storage": 50})
        nextcloud_backend.client.set_folder_quota.assert_called_once_with(
            7, _gib_to_bytes(50)
        )

    def test_get_resource_limits(self, nextcloud_backend):
        nextcloud_backend.client.get_resource_limits.return_value = {"storage": 40.0}
        assert nextcloud_backend.get_resource_limits("7") == {"storage": 40.0}


# ------------------------------------------------------------------
# Lifecycle: downscale / pause / restore
# ------------------------------------------------------------------

class TestLifecycle:
    def test_downscale_sets_quota_to_1gb(self, nextcloud_backend):
        assert nextcloud_backend.downscale_resource("7") is True
        nextcloud_backend.client.set_folder_quota.assert_called_once_with(
            7, _gib_to_bytes(1)
        )

    def test_pause_sets_quota_to_zero(self, nextcloud_backend):
        assert nextcloud_backend.pause_resource("7") is True
        nextcloud_backend.client.set_folder_quota.assert_called_once_with(7, 0)

    def test_restore_is_noop_returns_false(self, nextcloud_backend):
        assert nextcloud_backend.restore_resource("7") is False
        nextcloud_backend.client.set_folder_quota.assert_not_called()


# ------------------------------------------------------------------
# sync_resource_limits
# ------------------------------------------------------------------

class TestSyncResourceLimits:
    def test_skips_when_paused(self, nextcloud_backend, waldur_resource):
        waldur_resource.paused = True
        waldur_resource.downscaled = False
        nextcloud_backend.sync_resource_limits(waldur_resource, Mock())
        nextcloud_backend.client.set_folder_quota.assert_not_called()

    def test_skips_when_downscaled(self, nextcloud_backend, waldur_resource):
        waldur_resource.paused = False
        waldur_resource.downscaled = True
        nextcloud_backend.sync_resource_limits(waldur_resource, Mock())
        nextcloud_backend.client.set_folder_quota.assert_not_called()

    def test_pushes_waldur_limits_when_active(self, nextcloud_backend, waldur_resource):
        waldur_resource.paused = False
        waldur_resource.downscaled = False
        waldur_resource.limits = {"storage": 40}

        nextcloud_backend.sync_resource_limits(waldur_resource, Mock())

        nextcloud_backend.client.set_folder_quota.assert_called_once_with(
            7, _gib_to_bytes(40)
        )

    def test_restores_quota_after_downscale(self, nextcloud_backend, waldur_resource):
        """Restoring a resource: Waldur plan limits are pushed to Nextcloud regardless of current quota."""
        waldur_resource.paused = False
        waldur_resource.downscaled = False
        waldur_resource.limits = {"storage": 50}

        nextcloud_backend.sync_resource_limits(waldur_resource, Mock())

        nextcloud_backend.client.set_folder_quota.assert_called_once_with(
            7, _gib_to_bytes(50)
        )

    def test_uses_default_quota_when_limits_missing(self, nextcloud_backend, waldur_resource):
        waldur_resource.paused = False
        waldur_resource.downscaled = False
        waldur_resource.limits = None

        nextcloud_backend.sync_resource_limits(waldur_resource, Mock())

        nextcloud_backend.client.set_folder_quota.assert_called_once_with(
            7, _gib_to_bytes(nextcloud_backend.default_storage_quota_gb)
        )


# ------------------------------------------------------------------
# User management
# ------------------------------------------------------------------

class TestUserManagement:
    def test_add_users_returns_added_set(self, nextcloud_backend, waldur_resource):
        added = nextcloud_backend.add_users_to_resource(
            waldur_resource, {"alice", "bob"}
        )
        assert added == {"alice", "bob"}
        assert nextcloud_backend.client.add_user_to_group.call_count == 2

    def test_add_users_skips_failed_users(self, nextcloud_backend, waldur_resource):
        nextcloud_backend.client.add_user_to_group.side_effect = [
            None,
            NextcloudGroupError("user not found"),
        ]
        added = nextcloud_backend.add_users_to_resource(
            waldur_resource, {"alice", "bob"}
        )
        assert len(added) == 1

    def test_remove_users(self, nextcloud_backend, waldur_resource):
        removed = nextcloud_backend.remove_users_from_resource(
            waldur_resource, {"alice"}
        )
        assert removed == ["alice"]
        nextcloud_backend.client.remove_user_from_group.assert_called_once_with(
            "alice", GROUP_ID
        )

    def test_remove_users_logs_error_and_continues(self, nextcloud_backend, waldur_resource):
        nextcloud_backend.client.remove_user_from_group.side_effect = NextcloudGroupError("fail")
        removed = nextcloud_backend.remove_users_from_resource(
            waldur_resource, {"alice"}
        )
        assert removed == []

    def test_preprovision_users_calls_create_user(self, preprov_backend, waldur_resource):
        added = preprov_backend.add_users_to_resource(
            waldur_resource,
            {"alice"},
            user_emails={"alice": "alice@example.com"},
            user_attributes={"alice": {"full_name": "Alice A", "email": "alice@example.com"}},
        )

        assert added == {"alice"}
        preprov_backend.client.create_user.assert_called_once_with(
            "alice", 3, email="alice@example.com", display_name="Alice A"
        )
        preprov_backend.client.add_user_to_group.assert_called_once_with("alice", GROUP_ID)

    def test_preprovision_users_continues_on_create_failure(self, preprov_backend, waldur_resource):
        preprov_backend.client.create_user.side_effect = NextcloudAPIError("failed")

        added = preprov_backend.add_users_to_resource(waldur_resource, {"alice"})

        assert added == {"alice"}
        preprov_backend.client.add_user_to_group.assert_called_once_with("alice", GROUP_ID)

    def test_preprovision_refuses_uid_other_than_username(
        self, preprov_backend, waldur_resource, caplog
    ):
        """A hashed uid in the group could never be removed again (removal goes by username)."""
        preprov_backend.client.create_user.side_effect = None
        preprov_backend.client.create_user.return_value = "5f2b9c"

        added = preprov_backend.add_users_to_resource(waldur_resource, {"alice"})

        assert added == set()
        preprov_backend.client.add_user_to_group.assert_not_called()
        assert "occ user:delete 5f2b9c" in caplog.text

    @pytest.mark.parametrize(
        "provider",
        [None, {**PROVIDER, "settings": {"uniqueUid": True, "mappingUid": "sub"}}],
        ids=["unknown-provider", "unique-uid-on"],
    )
    def test_preprovision_skipped_when_provider_unusable(
        self, preprov_backend, waldur_resource, provider, caplog
    ):
        preprov_backend.client.get_oidc_provider.return_value = provider

        preprov_backend.add_users_to_resource(waldur_resource, {"alice"})
        preprov_backend.add_users_to_resource(waldur_resource, {"bob"})

        preprov_backend.client.create_user.assert_not_called()
        # Group add is still attempted: it works for users who already logged in.
        assert preprov_backend.client.add_user_to_group.call_count == 2
        # A failed check is re-run, so fixing Nextcloud needs no agent restart.
        assert preprov_backend.client.get_oidc_provider.call_count == 2
        assert "not pre-provisioning users" in caplog.text

    def test_provider_check_is_cached_once_it_passes(self, preprov_backend, waldur_resource):
        preprov_backend.add_users_to_resource(waldur_resource, {"alice"})
        preprov_backend.add_users_to_resource(waldur_resource, {"bob"})

        preprov_backend.client.get_oidc_provider.assert_called_once_with(3)
        assert preprov_backend.client.create_user.call_count == 2

    def test_provider_listing_unavailable_falls_back_to_uid_guard(
        self, preprov_backend, waldur_resource
    ):
        preprov_backend.client.get_oidc_provider.side_effect = NextcloudAPIError("404")

        added = preprov_backend.add_users_to_resource(waldur_resource, {"alice"})

        assert added == {"alice"}
        preprov_backend.client.create_user.assert_called_once()

    def test_no_provider_check_for_empty_batch(self, preprov_backend, waldur_resource):
        preprov_backend.add_users_to_resource(waldur_resource, set())
        preprov_backend.client.get_oidc_provider.assert_not_called()

    def test_invalid_uid_is_neither_provisioned_nor_added(self, preprov_backend, waldur_resource):
        added = preprov_backend.add_users_to_resource(
            waldur_resource, {"../groups/admin", "alice"}
        )
        assert added == {"alice"}
        preprov_backend.client.create_user.assert_called_once()
        preprov_backend.client.add_user_to_group.assert_called_once_with("alice", GROUP_ID)

    def test_invalid_uid_is_not_removed(self, nextcloud_backend, waldur_resource):
        removed = nextcloud_backend.remove_users_from_resource(waldur_resource, {"a/b"})
        assert removed == []
        nextcloud_backend.client.remove_user_from_group.assert_not_called()

    @pytest.mark.parametrize(
        ("provider", "expected"),
        [(PROVIDER, True), (None, False)],
    )
    def test_diagnostics_checks_provider(self, preprov_backend, provider, expected):
        preprov_backend.client.ping.return_value = True
        preprov_backend.client.list_group_folders.return_value = []
        preprov_backend.client.get_oidc_provider.return_value = provider

        assert preprov_backend.diagnostics() is expected

    def test_preprovision_requires_oidc_provider_id(self, nextcloud_settings, nextcloud_components):
        nextcloud_settings["preprovision_users"] = True
        with (
            patch("waldur_site_agent_nextcloud.backend.NextcloudClient"),
            pytest.raises(ValueError, match="oidc_provider_id"),
        ):
            NextcloudBackend(nextcloud_settings, nextcloud_components)

    def test_preprovision_is_off_by_default(self, nextcloud_settings, nextcloud_components, waldur_resource):
        with patch("waldur_site_agent_nextcloud.backend.NextcloudClient"):
            backend = NextcloudBackend(nextcloud_settings, nextcloud_components)
        backend.client = Mock(spec=NextcloudClient)

        backend.add_users_to_resource(waldur_resource, {"alice"})

        backend.client.create_user.assert_not_called()
        backend.client.add_user_to_group.assert_called_once_with("alice", GROUP_ID)

    def test_preprovision_disabled_skips_create_user(self, nextcloud_settings, nextcloud_components, waldur_resource):
        nextcloud_settings["preprovision_users"] = False
        with patch("waldur_site_agent_nextcloud.backend.NextcloudClient"):
            backend = NextcloudBackend(nextcloud_settings, nextcloud_components)
        backend.client = Mock(spec=NextcloudClient)

        backend.add_users_to_resource(
            waldur_resource,
            {"alice"},
            user_emails={"alice": "alice@example.com"},
            user_attributes={"alice": {"full_name": "Alice A"}},
        )
        backend.client.create_user.assert_not_called()
        backend.client.add_user_to_group.assert_called_once_with("alice", GROUP_ID)


# ------------------------------------------------------------------
# Metadata
# ------------------------------------------------------------------

class TestMetadata:
    def test_returns_folder_metadata(self, nextcloud_backend):
        nextcloud_backend.client.get_group_folder.return_value = {
            "id": 7,
            "mount_point": "My Project/My Storage",
            "groups": {GROUP_ID: 31},
            "size": _gib_to_bytes(3),
            "quota": _gib_to_bytes(40),
        }
        meta = nextcloud_backend.get_resource_metadata("7")
        assert meta["folder_id"] == 7
        assert meta["mount_point"] == "My Project/My Storage"
        assert GROUP_ID in meta["groups"]

    def test_returns_empty_dict_when_not_found(self, nextcloud_backend):
        nextcloud_backend.client.get_group_folder.side_effect = NextcloudGroupFolderError("gone")
        assert nextcloud_backend.get_resource_metadata("99") == {}


# ------------------------------------------------------------------
# Personal resource mode
# ------------------------------------------------------------------

PLAN_UUID = "11112222-3333-4444-5555-666677778888"
PERSONAL_BACKEND_ID = f"personal:{GROUP_ID}"


def _personal_backend(nextcloud_settings, nextcloud_components, **settings):
    nextcloud_settings.setdefault("oidc_provider_id", 3)
    nextcloud_settings.update(settings)
    with patch("waldur_site_agent_nextcloud.backend.NextcloudClient"):
        backend = NextcloudBackend(nextcloud_settings, nextcloud_components)
    backend.client = Mock(spec=NextcloudClient)
    backend.client.get_oidc_provider.return_value = PROVIDER
    backend.client.get_user_backend.return_value = "user_oidc"
    # The strict member read sees what the tests give list_group_members.
    backend.client.get_group_members.side_effect = (
        lambda group_id: backend.client.list_group_members(group_id)
    )
    # user_oidc returns the uid; it equals the username unless "unique user id" is on.
    backend.client.create_user.side_effect = lambda username, *args, **kwargs: username
    FakeNextcloud().install(backend.client)
    return backend


class FakeNextcloud:
    """Groups, their display names (the ledger), members and quotas, in memory.

    Wired into the Mock client so the additive quota is tested on outcomes
    (what each user's quota ends up as), not on call order.
    """

    def __init__(self):
        self.groups: dict[str, dict] = {}
        self.quotas: dict[str, str] = {}

    def install(self, client):
        client.fake = self
        client.create_group.side_effect = lambda g: self.groups.setdefault(
            g, {"name": g, "members": set()}
        )
        client.group_exists.side_effect = lambda g: g in self.groups
        client.delete_group.side_effect = lambda g: self.groups.pop(g, None)
        client.set_group_displayname.side_effect = self._set_name
        client.get_group_displaynames.side_effect = lambda search: {
            g: v["name"] for g, v in self.groups.items() if search in g
        }
        client.get_user_groups.side_effect = lambda u: sorted(
            g for g, v in self.groups.items() if u in v["members"]
        )
        client.add_user_to_group.side_effect = lambda u, g: self._group(g)["members"].add(u)
        client.remove_user_from_group.side_effect = lambda u, g: self.groups[g]["members"].discard(u)
        client.get_group_members.side_effect = lambda g: sorted(self._group(g)["members"])
        client.list_group_members.side_effect = lambda g: sorted(
            self.groups.get(g, {"members": set()})["members"]
        )
        client.set_user_quota.side_effect = lambda u, q: self.quotas.__setitem__(u, q)
        client.get_user_storage.side_effect = lambda u: (
            0, int(self.quotas[u]) if self.quotas.get(u, "").isdigit() else -3
        )
        # One read of the account: its backend (as the test sets get_user_backend)
        # and its quota (as get_user_storage reports it).
        client.get_user.side_effect = lambda u: {
            "backend": client.get_user_backend(u),
            "quota": {"used": 0, "quota": client.get_user_storage(u)[1]},
        }

    def _group(self, g):
        # An existing resource's group exists in Nextcloud; tests need not seed it.
        return self.groups.setdefault(g, {"name": g, "members": set()})

    def _set_name(self, g, name):
        self._group(g)["name"] = name

    def seed(self, group_id, members=(), gib=40, state="active"):
        """A personal group as an earlier run of the agent left it."""
        name = NextcloudBackend._ledger_name(_gib_to_bytes(gib), state)
        self.groups[group_id] = {"name": name, "members": set(members)}


@pytest.fixture
def personal_backend(nextcloud_settings, nextcloud_components):
    return _personal_backend(nextcloud_settings, nextcloud_components, resource_mode="personal")


@pytest.fixture
def new_resource(waldur_resource):
    waldur_resource.backend_id = ""
    waldur_resource.plan_uuid = None
    waldur_resource.plan_name = None
    return waldur_resource


def _personal_member(username):
    """A team member whose offering username equals the Waldur username."""
    return _member(username, username, email=f"{username}@example.org", full_name=f"{username} Test")


class TestResourceMode:
    def test_default_is_group_folder(self, nextcloud_backend, new_resource):
        assert nextcloud_backend._is_personal(new_resource) is False

    def test_personal_mode_requires_oidc_provider_id(self, nextcloud_settings, nextcloud_components):
        nextcloud_settings["resource_mode"] = "personal"
        with (
            patch("waldur_site_agent_nextcloud.backend.NextcloudClient"),
            pytest.raises(ValueError, match="oidc_provider_id"),
        ):
            NextcloudBackend(nextcloud_settings, nextcloud_components)

    def test_unknown_mode_is_rejected(self, nextcloud_settings, nextcloud_components):
        with pytest.raises(ValueError, match="Unknown Nextcloud resource mode"):
            _personal_backend(nextcloud_settings, nextcloud_components, resource_mode="shared")

    def test_plan_name_overrides_offering_mode(
        self, nextcloud_settings, nextcloud_components, new_resource
    ):
        backend = _personal_backend(
            nextcloud_settings, nextcloud_components, plan_resource_modes={"Free": "personal"}
        )
        new_resource.plan_name = "Free"
        assert backend._is_personal(new_resource) is True
        new_resource.plan_name = "Project folder"
        assert backend._is_personal(new_resource) is False

    def test_plan_uuid_matches_with_or_without_dashes(
        self, nextcloud_settings, nextcloud_components, new_resource
    ):
        from uuid import UUID

        new_resource.plan_uuid = UUID(PLAN_UUID)
        for key in (PLAN_UUID, UUID(PLAN_UUID).hex):
            backend = _personal_backend(
                nextcloud_settings, nextcloud_components, plan_resource_modes={key: "personal"}
            )
            assert backend._is_personal(new_resource) is True

    def test_existing_folder_stays_folder(self, personal_backend, waldur_resource):
        waldur_resource.backend_id = "7"
        assert personal_backend._is_personal(waldur_resource) is False

    def test_existing_personal_stays_personal(self, nextcloud_backend, waldur_resource):
        waldur_resource.backend_id = PERSONAL_BACKEND_ID
        assert nextcloud_backend._is_personal(waldur_resource) is True


GIB = _gib_to_bytes(1)
OTHER_GROUP = "waldur-11112222-3333-4444-5555-666677778888"


def _q(gib):
    return str(_gib_to_bytes(gib))


class TestPersonalCreate:
    def test_creates_group_without_folder_and_records_the_share(
        self, personal_backend, new_resource
    ):
        info = personal_backend.create_resource_with_id(new_resource, "ignored", {"team": []})
        personal_backend.client.create_group_folder.assert_not_called()
        personal_backend.client.list_group_folders.assert_not_called()
        assert info.backend_id == PERSONAL_BACKEND_ID
        assert info.limits == {"storage": 40}
        fake = personal_backend.client.fake
        assert fake.groups[GROUP_ID]["name"].endswith(f"(waldur: {_gib_to_bytes(40)} active)")

    def test_creates_accounts_sets_quota_and_adds_members(self, personal_backend, new_resource):
        fake = personal_backend.client.fake

        def set_user_quota(username, quota):
            if username == "bob":
                raise NextcloudAPIError("quota rejected")
            fake.quotas[username] = quota

        personal_backend.client.set_user_quota.side_effect = set_user_quota
        personal_backend.create_resource(
            new_resource, {"team": [_personal_member("alice"), _personal_member("bob")]}
        )
        # preprovision_users is off, but a quota needs an account.
        personal_backend.client.create_user.assert_any_call(
            "alice", 3, email="alice@example.org", display_name="alice Test"
        )
        personal_backend.client.create_user.assert_any_call(
            "bob", 3, email="bob@example.org", display_name="bob Test"
        )
        assert fake.quotas == {"alice": _q(40)}
        # bob's quota failed: not in the group, so membership sync retries him.
        assert fake.groups[GROUP_ID]["members"] == {"alice"}


class TestPersonalAdditive:
    """The quota is the base plus every personal share that covers the user."""

    def test_shares_of_several_resources_add_up(self, personal_backend, personal_resource):
        fake = personal_backend.client.fake
        fake.seed(OTHER_GROUP, members={"alice"}, gib=10)

        personal_backend.add_users_to_resource(personal_resource, {"alice"})

        assert fake.quotas["alice"] == _q(50)

    def test_base_quota_comes_first(self, nextcloud_settings, nextcloud_components, personal_resource):
        backend = _personal_backend(
            nextcloud_settings, nextcloud_components, resource_mode="personal",
            personal_base_quota_gb=5,
        )
        backend.add_users_to_resource(personal_resource, {"alice"})
        assert backend.client.fake.quotas["alice"] == _q(45)

    def test_leaving_one_resource_keeps_the_others(self, personal_backend, personal_resource):
        fake = personal_backend.client.fake
        fake.seed(GROUP_ID, members={"alice"}, gib=40)
        fake.seed(OTHER_GROUP, members={"alice"}, gib=10)

        assert personal_backend.remove_users_from_resource(personal_resource, {"alice"}) == ["alice"]

        assert fake.quotas["alice"] == _q(10)
        assert fake.groups[GROUP_ID]["members"] == set()

    def test_leaving_the_last_resource_goes_back_to_the_default(
        self, personal_backend, personal_resource
    ):
        fake = personal_backend.client.fake
        fake.seed(GROUP_ID, members={"alice"})

        personal_backend.remove_users_from_resource(personal_resource, {"alice"})

        assert fake.quotas["alice"] == "default"

    def test_group_folder_groups_do_not_count(self, personal_backend, personal_resource):
        fake = personal_backend.client.fake
        fake.groups[OTHER_GROUP] = {"name": OTHER_GROUP, "members": {"alice"}}  # no ledger

        personal_backend.add_users_to_resource(personal_resource, {"alice"})

        assert fake.quotas["alice"] == _q(40)

    def test_limit_change_reaches_every_member_with_their_other_shares(self, personal_backend):
        fake = personal_backend.client.fake
        fake.seed(GROUP_ID, members={"alice", "bob"}, gib=40)
        fake.seed(OTHER_GROUP, members={"bob"}, gib=10)

        personal_backend.set_resource_limits(PERSONAL_BACKEND_ID, {"storage": 100})

        assert fake.quotas == {"alice": _q(100), "bob": _q(110)}
        assert personal_backend.get_resource_limits(PERSONAL_BACKEND_ID) == {"storage": 100}
        personal_backend.client.set_folder_quota.assert_not_called()

    def test_pause_removes_only_this_share_and_restore_gives_it_back(self, personal_backend):
        fake = personal_backend.client.fake
        fake.seed(GROUP_ID, members={"alice"}, gib=40)
        fake.seed(OTHER_GROUP, members={"alice"}, gib=10)

        assert personal_backend.pause_resource(PERSONAL_BACKEND_ID) is True
        assert fake.quotas["alice"] == _q(10)

        assert personal_backend.downscale_resource(PERSONAL_BACKEND_ID) is True
        assert fake.quotas["alice"] == _q(11)

        assert personal_backend.restore_resource(PERSONAL_BACKEND_ID) is True
        assert fake.quotas["alice"] == _q(50)

    def test_termination_removes_the_share_and_deletes_the_group(
        self, personal_backend, personal_resource
    ):
        fake = personal_backend.client.fake
        fake.seed(GROUP_ID, members={"alice"}, gib=40)
        fake.seed(OTHER_GROUP, members={"alice"}, gib=10)

        personal_backend.delete_resource(personal_resource)

        assert fake.quotas["alice"] == _q(10)
        assert GROUP_ID not in fake.groups
        personal_backend.client.delete_group_folder.assert_not_called()


class TestPersonalReviewFixes:
    def test_paused_shares_fall_back_to_the_default_not_to_zero(
        self, nextcloud_settings, nextcloud_components
    ):
        """Base 0 and every share paused must not lock the user out of their space."""
        backend = _personal_backend(nextcloud_settings, nextcloud_components, resource_mode="personal")
        backend.client.fake.seed(GROUP_ID, members={"alice"}, gib=10)
        backend.pause_resource(PERSONAL_BACKEND_ID)
        assert backend.client.fake.quotas["alice"] == "default"

    @pytest.mark.parametrize(("base_gb", "quota"), [(0, "default"), (2, _q(2))])
    def test_pause_never_gives_unlimited_with_removal_none(
        self, nextcloud_settings, nextcloud_components, base_gb, quota
    ):
        """personal_quota_on_removal: none is for users with no share left, not paused ones."""
        backend = _personal_backend(
            nextcloud_settings,
            nextcloud_components,
            resource_mode="personal",
            personal_quota_on_removal="none",
            personal_base_quota_gb=base_gb,
        )
        backend.client.fake.seed(GROUP_ID, members={"alice"}, gib=10)
        assert backend.pause_resource(PERSONAL_BACKEND_ID) is True
        assert backend.client.fake.quotas["alice"] == quota

    def test_diagnostics_warns_without_base_quota(
        self, nextcloud_settings, nextcloud_components, caplog
    ):
        backend = _personal_backend(nextcloud_settings, nextcloud_components, resource_mode="personal")
        backend.ping = lambda *a, **k: False
        with caplog.at_level("WARNING"):
            backend.diagnostics()
        assert "personal_base_quota_gb is not set" in caplog.text

    def test_a_newer_share_from_waldur_reaches_existing_members(
        self, personal_backend, personal_resource
    ):
        fake = personal_backend.client.fake
        fake.seed(GROUP_ID, members={"alice"}, gib=10)  # recorded: 10; Waldur says 40

        personal_backend.add_users_to_resource(personal_resource, {"bob"})

        assert fake.quotas == {"alice": _q(40), "bob": _q(40)}

    def test_unchanged_share_does_not_recompute_existing_members(
        self, personal_backend, personal_resource
    ):
        fake = personal_backend.client.fake
        fake.seed(GROUP_ID, members={"alice"}, gib=40)

        personal_backend.add_users_to_resource(personal_resource, {"bob"})

        assert fake.quotas == {"bob": _q(40)}

    def test_state_change_without_a_recorded_share_returns_false(self, personal_backend, caplog):
        personal_backend.client.fake.groups[GROUP_ID] = {"name": GROUP_ID, "members": {"alice"}}
        assert personal_backend.pause_resource(PERSONAL_BACKEND_ID) is False
        assert personal_backend.restore_resource(PERSONAL_BACKEND_ID) is False
        assert "no recorded quota" in caplog.text

    def test_ledgers_are_read_once_per_recompute(self, personal_backend):
        fake = personal_backend.client.fake
        fake.seed(GROUP_ID, members={f"user{i}" for i in range(20)}, gib=10)

        personal_backend.set_resource_limits(PERSONAL_BACKEND_ID, {"storage": 20})

        prefix_reads = [
            c for c in personal_backend.client.get_group_displaynames.call_args_list
            if c.args == ("waldur-",)
        ]
        assert len(prefix_reads) == 1
        assert set(fake.quotas.values()) == {_q(20)}


class TestPersonalRateLimitBudget:
    """Nextcloud allows 50 quota changes per 10 minutes for the agent's admin."""

    def test_unchanged_quota_is_not_written_again(self, personal_backend):
        fake = personal_backend.client.fake
        fake.seed(GROUP_ID, members={f"user{i}" for i in range(10)}, gib=10)
        personal_backend.set_resource_limits(PERSONAL_BACKEND_ID, {"storage": 10})
        writes = personal_backend.client.set_user_quota.call_count

        personal_backend.set_resource_limits(PERSONAL_BACKEND_ID, {"storage": 10})

        assert personal_backend.client.set_user_quota.call_count == writes

    def test_default_is_always_written(self, personal_backend, personal_resource):
        fake = personal_backend.client.fake
        fake.seed(GROUP_ID, members={"alice"})
        personal_backend.remove_users_from_resource(personal_resource, {"alice"})
        personal_backend.client.set_user_quota.assert_called_once_with("alice", "default")


class TestPersonalUsage:
    def test_pull_reports_members_used_bytes_and_the_ordered_share(self, personal_backend):
        fake = personal_backend.client.fake
        fake.seed(GROUP_ID, members={"alice", "bob"}, gib=40)
        personal_backend.client.get_user_storage.side_effect = [
            (_gib_to_bytes(1), _gib_to_bytes(40)),
            (_gib_to_bytes(2), _gib_to_bytes(50)),
        ]
        info = personal_backend._pull_backend_resource(PERSONAL_BACKEND_ID)
        assert info.users == ["alice", "bob"]
        assert info.usage == {"TOTAL_ACCOUNT_USAGE": {"storage": 3.0}}
        assert info.limits == {"storage": 40}
        personal_backend.client.get_group_folder.assert_not_called()

    def test_pull_returns_none_when_group_missing(self, personal_backend):
        assert personal_backend._pull_backend_resource(PERSONAL_BACKEND_ID) is None

    def test_usage_report_mixes_folders_and_personal(self, personal_backend):
        personal_backend.client.fake.seed(GROUP_ID, members={"alice"})
        personal_backend.client.get_folder_usage.return_value = _gib_to_bytes(5)
        personal_backend.client.get_user_storage.side_effect = lambda u: (_gib_to_bytes(2), 0)
        report = personal_backend._get_usage_report(["7", PERSONAL_BACKEND_ID])
        assert report["7"] == {"TOTAL_ACCOUNT_USAGE": {"storage": 5.0}}
        assert report[PERSONAL_BACKEND_ID] == {"TOTAL_ACCOUNT_USAGE": {"storage": 2.0}}

    def test_storage_billed_is_the_ordered_share_times_members(
        self, nextcloud_settings, nextcloud_components
    ):
        nextcloud_components["storage_billed"] = {
            "measured_unit": "GB", "accounting_type": "usage", "label": "Storage billed",
        }
        backend = _personal_backend(nextcloud_settings, nextcloud_components, resource_mode="personal")
        backend.client.fake.seed(GROUP_ID, members={"alice", "bob", "carol"}, gib=10)

        usage = backend._get_usage_report([PERSONAL_BACKEND_ID])[PERSONAL_BACKEND_ID]

        assert usage["TOTAL_ACCOUNT_USAGE"]["storage_billed"] == 30.0

    def test_unreadable_members_leave_the_resource_out_of_the_report(
        self, nextcloud_settings, nextcloud_components
    ):
        """Billing must not count "could not read" as "no members"."""
        nextcloud_components["storage_billed"] = {
            "measured_unit": "GB", "accounting_type": "usage", "label": "Storage billed",
        }
        backend = _personal_backend(nextcloud_settings, nextcloud_components, resource_mode="personal")
        backend.client.fake.seed(GROUP_ID, members={"alice"}, gib=10)
        backend.client.get_group_members.side_effect = NextcloudAPIError("down")

        assert PERSONAL_BACKEND_ID not in backend._get_usage_report([PERSONAL_BACKEND_ID])

    def test_no_recorded_share_reports_no_storage_billed(
        self, nextcloud_settings, nextcloud_components
    ):
        nextcloud_components["storage_billed"] = {
            "measured_unit": "GB", "accounting_type": "usage", "label": "Storage billed",
        }
        backend = _personal_backend(nextcloud_settings, nextcloud_components, resource_mode="personal")
        backend.client.fake.groups[GROUP_ID] = {"name": GROUP_ID, "members": {"alice"}}

        usage = backend._get_usage_report([PERSONAL_BACKEND_ID])[PERSONAL_BACKEND_ID]

        assert "storage_billed" not in usage["TOTAL_ACCOUNT_USAGE"]

    def test_nothing_is_billed_while_paused(self, nextcloud_settings, nextcloud_components):
        nextcloud_components["storage_billed"] = {
            "measured_unit": "GB", "accounting_type": "usage", "label": "Storage billed",
        }
        backend = _personal_backend(nextcloud_settings, nextcloud_components, resource_mode="personal")
        backend.client.fake.seed(GROUP_ID, members={"alice"}, gib=10, state="paused")

        usage = backend._get_usage_report([PERSONAL_BACKEND_ID])[PERSONAL_BACKEND_ID]

        assert usage["TOTAL_ACCOUNT_USAGE"]["storage_billed"] == 0.0


class TestPersonalMembership:
    def test_add_user_creates_account_with_profile(self, personal_backend, personal_resource):
        added = personal_backend.add_users_to_resource(
            personal_resource,
            {"carol"},
            user_emails={"carol": "carol@example.org"},
            user_attributes={"carol": {"full_name": "Carol C"}},
        )
        assert added == {"carol"}
        personal_backend.client.create_user.assert_called_once_with(
            "carol", 3, email="carol@example.org", display_name="Carol C"
        )

    def test_add_user_whose_quota_fails_is_not_reported(self, personal_backend, personal_resource):
        personal_backend.client.set_user_quota.side_effect = NextcloudAPIError("no user")
        assert personal_backend.add_users_to_resource(personal_resource, {"carol"}) == set()
        assert personal_backend.client.fake.groups[GROUP_ID]["members"] == set()

    def test_folder_member_is_not_created_without_preprovision(
        self, nextcloud_backend, waldur_resource
    ):
        nextcloud_backend.add_users_to_resource(waldur_resource, {"carol"})
        nextcloud_backend.client.create_user.assert_not_called()
        nextcloud_backend.client.set_user_quota.assert_not_called()

    def test_remove_from_folder_keeps_quota(self, nextcloud_backend, waldur_resource):
        nextcloud_backend.remove_users_from_resource(waldur_resource, {"alice"})
        nextcloud_backend.client.set_user_quota.assert_not_called()


# ------------------------------------------------------------------
# Personal mode: review fixes
# ------------------------------------------------------------------


@pytest.fixture
def personal_resource(waldur_resource):
    waldur_resource.backend_id = PERSONAL_BACKEND_ID
    waldur_resource.paused = False
    waldur_resource.downscaled = False
    return waldur_resource


class TestPersonalQuotaSource:
    def test_unfetched_limits_leave_the_user_for_membership_sync(
        self, personal_backend, personal_resource
    ):
        """The offering-user event lists resources without limits; never guess the default."""
        personal_resource.limits = UNSET

        added = personal_backend.add_users_to_resource(personal_resource, {"alice"})

        assert added == set()
        personal_backend.client.set_user_quota.assert_not_called()

    def test_unfetched_limits_use_the_recorded_share(self, personal_backend, personal_resource):
        personal_backend.client.fake.seed(GROUP_ID, gib=8)
        personal_resource.limits = UNSET

        assert personal_backend.add_users_to_resource(personal_resource, {"alice"}) == {"alice"}

        assert personal_backend.client.fake.quotas["alice"] == _q(8)

    @pytest.mark.parametrize(("flag", "quota"), [("paused", "default"), ("downscaled", _q(1))])
    def test_member_of_paused_or_downscaled_resource_gets_that_share(
        self, personal_backend, personal_resource, flag, quota
    ):
        setattr(personal_resource, flag, True)

        personal_backend.add_users_to_resource(personal_resource, {"alice"})

        # A paused resource adds nothing: with no other share the user is back
        # at Nextcloud's default, never below it.
        assert personal_backend.client.fake.quotas["alice"] == quota


class TestPersonalAccountOwnership:
    def test_quota_is_not_set_on_an_account_of_another_backend(
        self, personal_backend, personal_resource, caplog
    ):
        personal_backend.client.get_user_backend.return_value = "Database"

        added = personal_backend.add_users_to_resource(personal_resource, {"alice"})

        assert added == set()
        personal_backend.client.set_user_quota.assert_not_called()
        assert "belongs to backend 'Database'" in caplog.text

    def test_quota_of_a_foreign_account_is_not_reset_on_removal(
        self, personal_backend, personal_resource
    ):
        personal_backend.client.fake.seed(GROUP_ID, members={"alice"})
        personal_backend.client.get_user_backend.return_value = "Database"

        removed = personal_backend.remove_users_from_resource(personal_resource, {"alice"})

        assert removed == ["alice"]
        personal_backend.client.set_user_quota.assert_not_called()


class TestPersonalRetries:
    def test_failed_group_add_takes_the_share_back(self, personal_backend, personal_resource):
        fake = personal_backend.client.fake
        fake.seed(OTHER_GROUP, members={"alice"}, gib=10)
        personal_backend.client.add_user_to_group.side_effect = NextcloudGroupError("down")

        added = personal_backend.add_users_to_resource(personal_resource, {"alice"})

        assert added == set()
        assert [c.args for c in personal_backend.client.set_user_quota.call_args_list] == [
            ("alice", _q(50)),
            ("alice", _q(10)),
        ]

    def test_failed_reset_keeps_the_user_for_the_next_sync(
        self, personal_backend, personal_resource
    ):
        fake = personal_backend.client.fake
        fake.seed(GROUP_ID, members={"alice"})
        personal_backend.client.set_user_quota.side_effect = NextcloudAPIError("down")

        removed = personal_backend.remove_users_from_resource(personal_resource, {"alice"})

        assert removed == []
        assert fake.groups[GROUP_ID]["members"] == {"alice"}

    def test_unreadable_groups_keep_the_user_for_the_next_sync(
        self, personal_backend, personal_resource
    ):
        fake = personal_backend.client.fake
        fake.seed(GROUP_ID, members={"alice"})
        personal_backend.client.get_user_groups.side_effect = NextcloudAPIError("down")

        assert personal_backend.remove_users_from_resource(personal_resource, {"alice"}) == []
        personal_backend.client.set_user_quota.assert_not_called()

    def test_termination_keeps_the_group_when_members_cannot_be_read(
        self, personal_backend, personal_resource
    ):
        personal_backend.client.fake.seed(GROUP_ID)
        personal_backend.client.get_group_members.side_effect = NextcloudAPIError("down")

        with pytest.raises(BackendError, match="Cannot read members"):
            personal_backend.delete_resource(personal_resource)

        assert GROUP_ID in personal_backend.client.fake.groups

    def test_termination_keeps_the_group_when_a_reset_fails(
        self, personal_backend, personal_resource
    ):
        fake = personal_backend.client.fake
        fake.seed(GROUP_ID, members={"alice", "bob"})

        def set_user_quota(user, quota):
            if user == "bob":
                raise NextcloudAPIError("down")
            fake.quotas[user] = quota

        personal_backend.client.set_user_quota.side_effect = set_user_quota

        with pytest.raises(BackendError, match="bob"):
            personal_backend.delete_resource(personal_resource)

        assert GROUP_ID in fake.groups


class TestPersonalQuotaOnRemoval:
    @pytest.mark.parametrize(("value", "expected"), [(None, "default"), ("none", "none"), (0, "0")])
    def test_accepted_values(self, nextcloud_settings, nextcloud_components, value, expected):
        settings = {} if value is None else {"personal_quota_on_removal": value}
        backend = _personal_backend(
            nextcloud_settings, nextcloud_components, resource_mode="personal", **settings
        )
        assert backend.personal_quota_on_removal == expected

    @pytest.mark.parametrize("value", ["defualt", "-1", "5 GB"])
    def test_rejected_values(self, nextcloud_settings, nextcloud_components, value):
        with pytest.raises(ValueError, match="personal_quota_on_removal"):
            _personal_backend(
                nextcloud_settings,
                nextcloud_components,
                resource_mode="personal",
                personal_quota_on_removal=value,
            )


def _billed_components(nextcloud_components, **extra):
    nextcloud_components["storage_billed"] = {
        "measured_unit": "GB", "accounting_type": "usage", "label": "Storage billed", **extra,
    }
    return nextcloud_components


class TestStorageBilledAccrual:
    """storage_billed is a level; the month's total must not be its last reading."""

    def test_storage_billed_is_accrued_in_gb_days(self, nextcloud_settings, nextcloud_components):
        backend = _personal_backend(
            nextcloud_settings, _billed_components(nextcloud_components), resource_mode="personal"
        )
        assert backend.accrued_usage_components() == {"storage_billed": 86400}

    def test_accrual_unit_hour(self, nextcloud_settings, nextcloud_components):
        backend = _personal_backend(
            nextcloud_settings,
            _billed_components(nextcloud_components, accrual_unit="hour"),
            resource_mode="personal",
        )
        assert backend.accrued_usage_components() == {"storage_billed": 3600}

    def test_unknown_accrual_unit_is_refused(self, nextcloud_settings, nextcloud_components):
        with pytest.raises(ValueError, match="accrual_unit"):
            _personal_backend(
                nextcloud_settings,
                _billed_components(nextcloud_components, accrual_unit="month"),
                resource_mode="personal",
            )

    def test_nothing_is_accrued_without_storage_billed(self, personal_backend):
        assert personal_backend.accrued_usage_components() == {}


class TestPersonalShareCommit:
    """A new share is recorded only once every member has the quota it implies."""

    def test_failed_limit_change_keeps_the_old_record_and_is_retried(self, personal_backend):
        fake = personal_backend.client.fake
        fake.seed(GROUP_ID, members={"alice", "bob"}, gib=10)

        def set_user_quota(user, quota):
            if user == "bob":
                raise NextcloudAPIError("429")
            fake.quotas[user] = quota

        personal_backend.client.set_user_quota.side_effect = set_user_quota
        with pytest.raises(BackendError, match="bob"):
            personal_backend.set_resource_limits(PERSONAL_BACKEND_ID, {"storage": 20})
        assert personal_backend.get_resource_limits(PERSONAL_BACKEND_ID) == {"storage": 10}

        personal_backend.client.set_user_quota.side_effect = (
            lambda u, q: fake.quotas.__setitem__(u, q)
        )
        personal_backend.set_resource_limits(PERSONAL_BACKEND_ID, {"storage": 20})
        assert fake.quotas == {"alice": _q(20), "bob": _q(20)}
        assert personal_backend.get_resource_limits(PERSONAL_BACKEND_ID) == {"storage": 20}

    def test_failed_pause_is_retried_by_the_next_status_sync(self, personal_backend):
        fake = personal_backend.client.fake
        fake.seed(GROUP_ID, members={"alice"}, gib=10)
        fake.seed(OTHER_GROUP, members={"alice"}, gib=5)
        personal_backend.client.set_user_quota.side_effect = NextcloudAPIError("down")

        assert personal_backend.pause_resource(PERSONAL_BACKEND_ID) is False
        assert "active" in fake.groups[GROUP_ID]["name"]

        personal_backend.client.set_user_quota.side_effect = (
            lambda u, q: fake.quotas.__setitem__(u, q)
        )
        assert personal_backend.pause_resource(PERSONAL_BACKEND_ID) is True
        assert fake.quotas["alice"] == _q(5)
        assert "paused" in fake.groups[GROUP_ID]["name"]

    def test_unchanged_record_is_not_written_again(self, personal_backend):
        personal_backend.client.fake.seed(GROUP_ID, members={"alice"}, gib=10)
        personal_backend.set_resource_limits(PERSONAL_BACKEND_ID, {"storage": 10})
        personal_backend.client.set_group_displayname.assert_not_called()

    def test_a_vanished_account_does_not_block_the_change(self, personal_backend):
        fake = personal_backend.client.fake
        fake.seed(GROUP_ID, members={"alice", "ghost"}, gib=10)
        real_get_user = personal_backend.client.get_user.side_effect

        def get_user(user):
            if user == "ghost":
                raise NextcloudAPIError("no such user", ocs_statuscode=404)
            return real_get_user(user)

        personal_backend.client.get_user.side_effect = get_user
        personal_backend.set_resource_limits(PERSONAL_BACKEND_ID, {"storage": 20})

        assert fake.quotas == {"alice": _q(20)}
        assert personal_backend.get_resource_limits(PERSONAL_BACKEND_ID) == {"storage": 20}


class TestPersonalSyncCost:
    """Status sync and limit sync run on every cycle for every resource."""

    def test_status_sync_leaves_a_share_already_in_that_state_alone(self, personal_backend):
        fake = personal_backend.client.fake
        fake.seed(GROUP_ID, members={"alice"}, gib=10)
        fake.seed(OTHER_GROUP, members={"bob"}, gib=10, state="paused")
        client = personal_backend.client

        assert personal_backend.restore_resource(PERSONAL_BACKEND_ID) is True
        assert personal_backend.pause_resource(f"personal:{OTHER_GROUP}") is True

        client.get_group_members.assert_not_called()
        client.get_user.assert_not_called()
        client.set_group_displayname.assert_not_called()

    def test_a_recompute_reads_each_member_once(self, personal_backend):
        fake = personal_backend.client.fake
        fake.seed(GROUP_ID, members={"alice", "bob"}, gib=10)
        client = personal_backend.client
        personal_backend.set_resource_limits(PERSONAL_BACKEND_ID, {"storage": 10})
        client.reset_mock(return_value=False, side_effect=False)

        personal_backend.set_resource_limits(PERSONAL_BACKEND_ID, {"storage": 10})

        assert client.get_user.call_count == 2
        # get_user_backend / get_user_storage run only inside the fake's get_user.
        assert client.get_user_backend.call_count == 2
        assert client.get_user_storage.call_count == 2
        client.set_user_quota.assert_not_called()
