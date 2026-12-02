"""Unit tests for NextcloudClient."""

import pytest
import respx
import httpx

from waldur_site_agent_nextcloud.client import (
    NextcloudClient,
    _bytes_to_gib,
    _gib_to_bytes,
    is_valid_uid,
)
from waldur_site_agent_nextcloud.exceptions import (
    NextcloudAPIError,
    NextcloudAuthError,
    NextcloudGroupError,
    NextcloudGroupFolderError,
)

BASE_URL = "https://nextcloud.example.com"
OCS = f"{BASE_URL}/ocs/v2.php"
GF = f"{BASE_URL}/apps/groupfolders/folders"


def _ocs_ok(data=None):
    return {
        "ocs": {
            "meta": {"status": "ok", "statuscode": 100, "message": "OK"},
            "data": data or {},
        }
    }


def _ocs_err(code=404, message="not found"):
    return {
        "ocs": {
            "meta": {"status": "failure", "statuscode": code, "message": message},
            "data": None,
        }
    }


@pytest.fixture
def client():
    return NextcloudClient(BASE_URL, "admin", "secret")


# ------------------------------------------------------------------
# _make_request
# ------------------------------------------------------------------

@respx.mock
def test_make_request_auth_error(client):
    respx.get(f"{OCS}/cloud/users/foo").mock(
        return_value=httpx.Response(401)
    )
    with pytest.raises(NextcloudAuthError):
        client._make_request("GET", f"{OCS}/cloud/users/foo")


@respx.mock
def test_make_request_connect_error(client):
    respx.get(f"{OCS}/cloud/users/foo").mock(side_effect=httpx.ConnectError("refused"))
    with pytest.raises(NextcloudAPIError, match="Cannot connect"):
        client._make_request("GET", f"{OCS}/cloud/users/foo")


# ------------------------------------------------------------------
# ping
# ------------------------------------------------------------------

@respx.mock
def test_ping_success(client):
    respx.get(f"{BASE_URL}/status.php").mock(
        return_value=httpx.Response(200, json={"installed": True, "version": "29.0.0"})
    )
    assert client.ping() is True


@respx.mock
def test_ping_not_installed(client):
    respx.get(f"{BASE_URL}/status.php").mock(
        return_value=httpx.Response(200, json={"installed": False})
    )
    assert client.ping() is False


@respx.mock
def test_ping_connect_error(client):
    respx.get(f"{BASE_URL}/status.php").mock(
        side_effect=httpx.ConnectError("refused")
    )
    assert client.ping() is False


# ------------------------------------------------------------------
# Groups
# ------------------------------------------------------------------

@respx.mock
def test_group_exists_true(client):
    respx.get(f"{OCS}/cloud/groups/mygroup").mock(
        return_value=httpx.Response(200, json=_ocs_ok({"users": []}))
    )
    assert client.group_exists("mygroup") is True


@respx.mock
def test_group_exists_false(client):
    respx.get(f"{OCS}/cloud/groups/missing").mock(
        return_value=httpx.Response(200, json=_ocs_err())
    )
    assert client.group_exists("missing") is False


@respx.mock
def test_create_group(client):
    # group_exists → False
    respx.get(f"{OCS}/cloud/groups/newgroup").mock(
        return_value=httpx.Response(200, json=_ocs_err())
    )
    respx.post(f"{OCS}/cloud/groups").mock(
        return_value=httpx.Response(200, json=_ocs_ok())
    )
    client.create_group("newgroup")  # should not raise


@respx.mock
def test_create_group_already_exists(client):
    respx.get(f"{OCS}/cloud/groups/existing").mock(
        return_value=httpx.Response(200, json=_ocs_ok({"users": []}))
    )
    # No POST should be made
    client.create_group("existing")


@respx.mock
def test_delete_group(client):
    respx.get(f"{OCS}/cloud/groups/g1").mock(
        return_value=httpx.Response(200, json=_ocs_ok({"users": []}))
    )
    respx.delete(f"{OCS}/cloud/groups/g1").mock(
        return_value=httpx.Response(200, json=_ocs_ok())
    )
    client.delete_group("g1")


@respx.mock
def test_list_group_members(client):
    respx.get(f"{OCS}/cloud/groups/g1").mock(
        return_value=httpx.Response(
            200, json=_ocs_ok({"users": ["alice", "bob"]})
        )
    )
    assert client.list_group_members("g1") == ["alice", "bob"]


@respx.mock
def test_add_user_to_group(client):
    respx.post(f"{OCS}/cloud/users/alice/groups").mock(
        return_value=httpx.Response(200, json=_ocs_ok())
    )
    client.add_user_to_group("alice", "g1")


@respx.mock
def test_add_user_to_group_already_in_group(client):
    respx.post(f"{OCS}/cloud/users/alice/groups").mock(
        return_value=httpx.Response(200, json=_ocs_err(102, "User already in group"))
    )
    client.add_user_to_group("alice", "g1")  # must not raise


@respx.mock
def test_add_user_to_group_already_in_group_http_400(client):
    # OCS v2 answers custom status codes with HTTP 400 and the OCS body
    respx.post(f"{OCS}/cloud/users/alice/groups").mock(
        return_value=httpx.Response(400, json=_ocs_err(102, "User already in group"))
    )
    client.add_user_to_group("alice", "g1")  # must not raise


@respx.mock
def test_add_user_to_group_error(client):
    respx.post(f"{OCS}/cloud/users/alice/groups").mock(
        return_value=httpx.Response(200, json=_ocs_err(998, "not allowed"))
    )
    with pytest.raises(NextcloudGroupError):
        client.add_user_to_group("alice", "g1")


@respx.mock
def test_remove_user_from_group(client):
    respx.delete(f"{OCS}/cloud/users/alice/groups").mock(
        return_value=httpx.Response(200, json=_ocs_ok())
    )
    client.remove_user_from_group("alice", "g1")


# ------------------------------------------------------------------
# create_user
# ------------------------------------------------------------------

PROVISION = f"{OCS}/apps/user_oidc/api/v1/user"


# Shape as returned by user_oidc 8.13 (trimmed)
PROVIDERS = [
    {
        "id": 1,
        "identifier": "keycloak",
        "clientId": "nextcloud",
        "settings": {"uniqueUid": False, "mappingUid": "preferred_username"},
    },
    {"id": 2, "identifier": "other", "settings": {"uniqueUid": True}},
]


@respx.mock
def test_get_oidc_provider_found(client):
    respx.get(f"{OCS}/apps/user_oidc/api/v1/provider").mock(
        return_value=httpx.Response(200, json=_ocs_ok(PROVIDERS))
    )
    provider = client.get_oidc_provider(2)
    assert provider is not None
    assert provider["identifier"] == "other"


@respx.mock
def test_get_oidc_provider_missing(client):
    respx.get(f"{OCS}/apps/user_oidc/api/v1/provider").mock(
        return_value=httpx.Response(200, json=_ocs_ok(PROVIDERS))
    )
    assert client.get_oidc_provider(99) is None


@respx.mock
def test_get_oidc_provider_endpoint_unavailable(client):
    respx.get(f"{OCS}/apps/user_oidc/api/v1/provider").mock(
        return_value=httpx.Response(404, text="Not Found")
    )
    with pytest.raises(NextcloudAPIError):
        client.get_oidc_provider(1)


@respx.mock
def test_create_user_success(client):
    respx.get(f"{OCS}/cloud/users/alice").mock(
        return_value=httpx.Response(404, json=_ocs_err(404, "User does not exist"))
    )
    post_route = respx.post(PROVISION).mock(
        return_value=httpx.Response(200, json=_ocs_ok({"user_id": "alice"}))
    )
    uid = client.create_user("alice", 3, email="alice@example.com", display_name="Alice A")
    assert uid == "alice"
    body = post_route.calls.last.request.content.decode()
    assert "providerId=3" in body
    assert "userId=alice" in body
    assert "email=alice%40example.com" in body
    assert "displayName=Alice+A" in body
    assert "password" not in body


@respx.mock
def test_create_user_noop_when_already_exists(client):
    respx.get(f"{OCS}/cloud/users/alice").mock(
        return_value=httpx.Response(200, json=_ocs_ok({"id": "alice"}))
    )
    post_route = respx.post(PROVISION).mock(
        return_value=httpx.Response(200, json=_ocs_ok({"user_id": "alice"}))
    )
    assert client.create_user("alice", 3) == "alice"
    assert not post_route.called


@respx.mock
def test_create_user_minimal(client):
    respx.get(f"{OCS}/cloud/users/bob").mock(
        return_value=httpx.Response(404, json=_ocs_err(404, "User does not exist"))
    )
    post_route = respx.post(PROVISION).mock(
        return_value=httpx.Response(200, json=_ocs_ok({"user_id": "bob"}))
    )
    client.create_user("bob", 3)
    body = post_route.calls.last.request.content.decode()
    assert "email" not in body
    assert "displayName" not in body


@respx.mock
def test_create_user_returns_uid_from_user_oidc(client):
    """With "unique user id" on, user_oidc stores the account under another uid."""
    respx.get(f"{OCS}/cloud/users/alice").mock(
        return_value=httpx.Response(404, json=_ocs_err(404, "User does not exist"))
    )
    respx.post(PROVISION).mock(
        return_value=httpx.Response(200, json=_ocs_ok({"user_id": "5f2b9c"}))
    )
    assert client.create_user("alice", 3) == "5f2b9c"


@respx.mock
def test_create_user_raises_on_api_error(client):
    respx.get(f"{OCS}/cloud/users/alice").mock(
        return_value=httpx.Response(404, json=_ocs_err(404, "User does not exist"))
    )
    respx.post(PROVISION).mock(
        return_value=httpx.Response(400, json=_ocs_err(400, "Provider not found"))
    )
    with pytest.raises(NextcloudAPIError, match="Failed to create user alice") as exc_info:
        client.create_user("alice", 99)
    assert exc_info.value.ocs_statuscode == 400


# ------------------------------------------------------------------
# Group Folders
# ------------------------------------------------------------------

FOLDER_DATA = {
    "id": 7,
    "mount_point": "waldur-abc123",
    "groups": {"waldur-abc123": 31},
    "quota": _gib_to_bytes(25),
    "size": _gib_to_bytes(3),
    "acl": False,
}


@respx.mock
def test_create_group_folder(client):
    respx.post(f"{GF}").mock(
        return_value=httpx.Response(200, json=_ocs_ok({"id": 7}))
    )
    folder_id = client.create_group_folder("waldur-abc123")
    assert folder_id == 7


@respx.mock
def test_create_group_folder_error(client):
    respx.post(f"{GF}").mock(
        return_value=httpx.Response(200, json=_ocs_err(500, "server error"))
    )
    with pytest.raises(NextcloudGroupFolderError):
        client.create_group_folder("bad")


@respx.mock
def test_get_group_folder(client):
    respx.get(f"{GF}/7").mock(
        return_value=httpx.Response(200, json=_ocs_ok(FOLDER_DATA))
    )
    folder = client.get_group_folder(7)
    assert folder["id"] == 7
    assert folder["mount_point"] == "waldur-abc123"


@respx.mock
def test_delete_group_folder(client):
    respx.delete(f"{GF}/7").mock(
        return_value=httpx.Response(200, json=_ocs_ok({"success": True}))
    )
    client.delete_group_folder(7)


@respx.mock
def test_add_group_to_folder(client):
    respx.post(f"{GF}/7/groups").mock(
        return_value=httpx.Response(200, json=_ocs_ok())
    )
    client.add_group_to_folder(7, "waldur-abc123")


@respx.mock
def test_set_group_permissions(client):
    respx.post(f"{GF}/7/groups/waldur-abc123").mock(
        return_value=httpx.Response(200, json=_ocs_ok())
    )
    client.set_group_permissions(7, "waldur-abc123", 15)


@respx.mock
def test_set_group_permissions_error(client):
    respx.post(f"{GF}/7/groups/waldur-abc123").mock(
        return_value=httpx.Response(200, json=_ocs_err(500, "server error"))
    )
    with pytest.raises(NextcloudGroupFolderError):
        client.set_group_permissions(7, "waldur-abc123", 15)


@respx.mock
def test_set_folder_quota(client):
    respx.post(f"{GF}/7/quota").mock(
        return_value=httpx.Response(200, json=_ocs_ok({"success": True}))
    )
    client.set_folder_quota(7, _gib_to_bytes(25))


@respx.mock
def test_get_folder_usage(client):
    respx.get(f"{GF}/7").mock(
        return_value=httpx.Response(200, json=_ocs_ok(FOLDER_DATA))
    )
    usage = client.get_folder_usage(7)
    assert usage == _gib_to_bytes(3)


@respx.mock
def test_get_folder_usage_raises_on_error(client):
    """Errors must propagate so callers can omit the folder from the report.

    Degrading to 0 here would make a transient outage indistinguishable from
    genuinely empty storage, and the reporting path would overwrite the
    period's real usage with 0 GiB.
    """
    respx.get(f"{GF}/99").mock(
        return_value=httpx.Response(200, json=_ocs_err())
    )
    with pytest.raises(NextcloudGroupFolderError):
        client.get_folder_usage(99)


# ------------------------------------------------------------------
# Utility functions
# ------------------------------------------------------------------

def test_gib_to_bytes():
    assert _gib_to_bytes(1) == 1024**3
    assert _gib_to_bytes(25) == 25 * 1024**3
    assert _gib_to_bytes(25.9) == 25 * 1024**3  # float truncated to int


def test_bytes_to_gib():
    assert _bytes_to_gib(1024**3) == 1.0
    assert _bytes_to_gib(25 * 1024**3) == 25.0
    assert _bytes_to_gib(1024**3 - 1) == 1.0   # rounds to 2 decimal places
    assert _bytes_to_gib(512 * 1024**2) == 0.5  # sub-GB values preserved
    assert _bytes_to_gib(0) == 0.0


# ------------------------------------------------------------------
# Review fixes: path escaping, uid validation, existence check
# ------------------------------------------------------------------


@respx.mock
def test_user_exists_false_only_for_not_found(client):
    respx.get(f"{OCS}/cloud/users/ghost").mock(
        return_value=httpx.Response(404, json=_ocs_err(404, "User does not exist"))
    )
    assert client.user_exists("ghost") is False


@respx.mock
def test_user_exists_raises_on_server_error(client):
    """A 5xx must not be read as "missing": create_user would then run for an existing user."""
    respx.get(f"{OCS}/cloud/users/alice").mock(return_value=httpx.Response(503, text="busy"))
    with pytest.raises(NextcloudAPIError):
        client.user_exists("alice")


@respx.mock
def test_create_user_does_not_post_when_existence_unknown(client):
    respx.get(f"{OCS}/cloud/users/alice").mock(return_value=httpx.Response(500, text="boom"))
    post_route = respx.post(PROVISION).mock(
        return_value=httpx.Response(200, json=_ocs_ok({"user_id": "alice"}))
    )
    with pytest.raises(NextcloudAPIError):
        client.create_user("alice", 3)
    assert not post_route.called


@respx.mock
def test_create_user_tolerates_non_dict_data(client):
    respx.get(f"{OCS}/cloud/users/alice").mock(
        return_value=httpx.Response(404, json=_ocs_err(404, "User does not exist"))
    )
    respx.post(PROVISION).mock(return_value=httpx.Response(200, json=_ocs_ok(["unexpected"])))
    assert client.create_user("alice", 3) == "alice"


@respx.mock
def test_path_segments_are_escaped(client):
    """A crafted name cannot reach another OCS endpoint as admin."""
    route = respx.get().mock(
        return_value=httpx.Response(404, json=_ocs_err(404, "User does not exist"))
    )
    assert client.user_exists("../groups/admin") is False
    assert route.calls.last.request.url.raw_path == b"/ocs/v2.php/cloud/users/..%2Fgroups%2Fadmin"


@respx.mock
def test_username_with_query_is_escaped(client):
    route = respx.post().mock(return_value=httpx.Response(200, json=_ocs_ok()))
    client.add_user_to_group("alice?x=1", "g1")
    assert route.calls.last.request.url.raw_path == b"/ocs/v2.php/cloud/users/alice%3Fx%3D1/groups"


@pytest.mark.parametrize(
    ("username", "valid"),
    [
        ("alice", True),
        ("alice.smith@example.org", True),
        ("o'brien-2_x", True),
        ("../groups/admin", False),
        ("alice?x=1", False),
        ("alice#frag", False),
        ("..", False),
        (" alice", False),
        ("", False),
        ("ålice", False),
    ],
)
def test_is_valid_uid(username, valid):
    assert is_valid_uid(username) is valid


# ------------------------------------------------------------------
# Personal quota
# ------------------------------------------------------------------

@respx.mock
def test_set_user_quota_puts_quota_key(client):
    route = respx.put(f"{OCS}/cloud/users/alice").mock(
        return_value=httpx.Response(200, json=_ocs_ok())
    )
    client.set_user_quota("alice", str(_gib_to_bytes(50)))
    assert route.called
    body = route.calls.last.request.content.decode()
    assert "key=quota" in body
    assert f"value={_gib_to_bytes(50)}" in body


@respx.mock
def test_set_user_quota_raises_for_unknown_user(client):
    respx.put(f"{OCS}/cloud/users/ghost").mock(
        return_value=httpx.Response(200, json=_ocs_err(101, "user does not exist"))
    )
    with pytest.raises(NextcloudAPIError):
        client.set_user_quota("ghost", "default")


@respx.mock
def test_get_user_storage_reads_used_and_quota(client):
    respx.get(f"{OCS}/cloud/users/alice").mock(
        return_value=httpx.Response(
            200, json=_ocs_ok({"id": "alice", "quota": {"used": 1024, "quota": _gib_to_bytes(5)}})
        )
    )
    assert client.get_user_storage("alice") == (1024, _gib_to_bytes(5))


@respx.mock
def test_get_user_storage_tolerates_an_unset_up_quota(client):
    respx.get(f"{OCS}/cloud/users/alice").mock(
        return_value=httpx.Response(200, json=_ocs_ok({"id": "alice", "quota": {"quota": "none"}}))
    )
    assert client.get_user_storage("alice") == (0, -3)


@respx.mock
def test_get_group_members_raises_instead_of_returning_nobody(client):
    respx.get(f"{OCS}/cloud/groups/g1").mock(return_value=httpx.Response(500, text="boom"))
    with pytest.raises(NextcloudAPIError):
        client.get_group_members("g1")
    assert client.list_group_members("g1") == []  # the lenient variant is unchanged


@respx.mock
def test_get_user_backend(client):
    alice = respx.get(f"{OCS}/cloud/users/alice").mock(
        return_value=httpx.Response(200, json=_ocs_ok({"id": "alice", "backend": "user_oidc"}))
    )
    respx.get(f"{OCS}/cloud/users/ghost").mock(
        return_value=httpx.Response(404, json=_ocs_err(404, "User does not exist"))
    )
    assert client.get_user_backend("alice") == "user_oidc"
    assert alice.call_count == 1  # one read, not an existence check and then a read
    assert client.get_user_backend("ghost") is None


@respx.mock
def test_get_user_backend_raises_when_existence_is_unknown(client):
    respx.get(f"{OCS}/cloud/users/alice").mock(return_value=httpx.Response(500, text="boom"))
    with pytest.raises(NextcloudAPIError):
        client.get_user_backend("alice")


def test_storage_of_reads_the_quota_from_user_details():
    assert NextcloudClient.storage_of({"quota": {"used": 5, "quota": 10}}) == (5, 10)
    assert NextcloudClient.storage_of({"quota": {"quota": "none"}}) == (0, -3)
    assert NextcloudClient.storage_of({}) == (0, -3)


# ------------------------------------------------------------------
# Personal storage ledger: group display names and a user's groups
# ------------------------------------------------------------------


@respx.mock
def test_group_displaynames_are_read_in_pages(client):
    """Nextcloud refuses a limit above its maximum, so the client pages at 100."""
    page1 = [{"id": f"waldur-{i}", "displayname": f"d{i}"} for i in range(100)]
    page2 = [{"id": "waldur-x", "displayname": "dx"}]
    route = respx.get(f"{OCS}/cloud/groups/details").mock(
        side_effect=[
            httpx.Response(200, json=_ocs_ok({"groups": page1})),
            httpx.Response(200, json=_ocs_ok({"groups": page2})),
        ]
    )
    names = client.get_group_displaynames("waldur-")
    assert len(names) == 101
    assert names["waldur-x"] == "dx"
    assert [dict(c.request.url.params)["offset"] for c in route.calls] == ["0", "100"]
    assert {dict(c.request.url.params)["limit"] for c in route.calls} == {"100"}


@respx.mock
def test_group_displaynames_raise_when_unreadable(client):
    respx.get(f"{OCS}/cloud/groups/details").mock(return_value=httpx.Response(500))
    with pytest.raises(NextcloudAPIError):
        client.get_group_displaynames("waldur-")


@respx.mock
def test_set_group_displayname(client):
    route = respx.put(f"{OCS}/cloud/groups/waldur-a").mock(
        return_value=httpx.Response(200, json=_ocs_ok())
    )
    client.set_group_displayname("waldur-a", "Personal storage 1 GiB per member")
    body = route.calls.last.request.content.decode()
    assert "key=displayname" in body


@respx.mock
def test_get_user_groups(client):
    respx.get(f"{OCS}/cloud/users/alice/groups").mock(
        return_value=httpx.Response(200, json=_ocs_ok({"groups": ["waldur-a", "admin"]}))
    )
    assert client.get_user_groups("alice") == ["waldur-a", "admin"]
