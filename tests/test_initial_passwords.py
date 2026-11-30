"""Initial passwords a backend created accounts with, handed to Waldur."""

from __future__ import annotations

import json
import logging
from types import SimpleNamespace

import httpx

from waldur_site_agent.common import initial_passwords

OFFERING = "8f6c0000000000000000000000000001"
BASE = "https://waldur.example.com"


class FakeBackend:
    issues_initial_passwords = True

    def __init__(self, passwords: dict[str, str]):
        self.passwords = passwords
        self.asked: list[str] = []

    def initial_password(self, username: str) -> str | None:
        self.asked.append(username)
        return self.passwords.get(username)


class FakeWaldur:
    """Answers the offering-user listing from ``pages`` and records every push."""

    def __init__(self, *pages: list[dict], refuse: frozenset = frozenset()):
        self.pages = pages
        self.refuse = refuse
        self.listings: list[httpx.Request] = []
        self.pushed: dict[str, str] = {}
        self.usernames: dict[str, str | None] = {}

    def handle(self, request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            self.listings.append(request)
            page = int(request.url.params.get("page", "1"))
            headers = {}
            if page < len(self.pages):
                headers["Link"] = (
                    f'<{BASE}{initial_passwords.OFFERING_USERS_PATH}?page={page + 1}>; rel="next"'
                )
            return httpx.Response(200, json=self.pages[page - 1], headers=headers)
        uuid = request.url.path.split("/")[-3]
        if uuid in self.refuse:
            return httpx.Response(400, json={"detail": "refused"})
        body = json.loads(request.content)
        self.pushed[uuid] = body["password"]
        self.usernames[uuid] = body.get("username")
        return httpx.Response(200)

    def client(self) -> SimpleNamespace:
        http = httpx.Client(base_url=BASE, transport=httpx.MockTransport(self.handle))
        return SimpleNamespace(get_httpx_client=lambda: http)


def _row(username: str, uuid: str, stored: bool = False) -> dict:
    return {"uuid": uuid, "username": username, "has_initial_password": stored}


def _push(waldur: FakeWaldur, backend, members) -> dict | None:
    client = waldur.client()
    waiting = initial_passwords.waiting_offering_users(client, OFFERING)
    if waiting:
        initial_passwords.push_initial_passwords(client, backend, waiting, members)
    return waiting


def test_a_members_password_is_stored_when_waldur_has_none():
    waldur = FakeWaldur([_row("ada", "u-ada")])

    _push(waldur, FakeBackend({"ada": "pw-ada"}), {"ada"})

    assert waldur.pushed == {"u-ada": "pw-ada"}
    # Waldur refuses it if Ada has been renamed since the listing.
    assert waldur.usernames == {"u-ada": "ada"}
    params = waldur.listings[0].url.params
    assert params["offering_uuid"] == OFFERING
    assert params["has_initial_password"] == "false"
    assert params["state"] == "OK"


def test_only_the_resources_members_the_backend_has_a_password_for():
    waldur = FakeWaldur([_row("ada", "u-ada"), _row("bob", "u-bob"), _row("eve", "u-eve")])
    backend = FakeBackend({"ada": "pw-ada", "eve": "pw-eve"})

    _push(waldur, backend, {"ada", "bob"})

    assert waldur.pushed == {"u-ada": "pw-ada"}
    assert backend.asked == ["ada", "bob"]


def test_every_page_of_the_listing_is_read():
    waldur = FakeWaldur([_row("ada", "u-ada")], [_row("bob", "u-bob")])

    _push(waldur, FakeBackend({"ada": "pw-ada", "bob": "pw-bob"}), {"ada", "bob"})

    assert waldur.pushed == {"u-ada": "pw-ada", "u-bob": "pw-bob"}


def test_a_waldur_without_initial_passwords_is_sent_nothing():
    waldur = FakeWaldur([{"uuid": "u-ada", "username": "ada"}])
    backend = FakeBackend({"ada": "pw-ada"})

    _push(waldur, backend, {"ada"})

    assert waldur.pushed == {}
    assert backend.asked == []


def test_a_stored_member_leaves_the_waiting_list_so_a_later_resource_skips_them():
    waldur = FakeWaldur([_row("ada", "u-ada"), _row("bob", "u-bob")])

    waiting = _push(waldur, FakeBackend({"ada": "pw-ada"}), {"ada", "bob"})

    assert waiting == {"bob": "u-bob"}


def test_a_next_page_link_to_another_server_is_not_followed():
    waldur = FakeWaldur([_row("ada", "u-ada")], [_row("bob", "u-bob")])
    handle = waldur.handle

    def redirect_elsewhere(request: httpx.Request) -> httpx.Response:
        response = handle(request)
        if "Link" in response.headers:
            response.headers["Link"] = '<https://evil.example.com/steal?page=2>; rel="next"'
        return response

    waldur.handle = redirect_elsewhere

    waiting = _push(waldur, FakeBackend({}), {"ada", "bob"})

    assert waiting == {"ada": "u-ada"}
    assert len(waldur.listings) == 1


def test_a_refused_push_is_logged_without_the_password_and_the_rest_still_go(caplog):
    waldur = FakeWaldur([_row("ada", "u-ada"), _row("bob", "u-bob")], refuse=frozenset({"u-ada"}))

    with caplog.at_level(logging.WARNING):
        _push(waldur, FakeBackend({"ada": "pw-ada", "bob": "pw-bob"}), {"ada", "bob"})

    assert waldur.pushed == {"u-bob": "pw-bob"}
    assert "ada" in caplog.text
    assert "pw-ada" not in caplog.text
