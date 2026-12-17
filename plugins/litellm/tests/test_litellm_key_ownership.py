"""Which proxy keys belong to a resource: the ownership stamp, and the create refusal.

Key aliases share the proxy's one global namespace, and under ``slug`` the slot pattern
``^<backend_id>-\\d+$`` is chosen by whoever orders the resource. These tests pin down
that a key matching the pattern is touched only when the plugin minted it for that
resource, and that a create over keys it does not own is refused rather than pruning or
adopting them.
"""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Optional
from unittest import mock

import pytest
from waldur_site_agent_litellm.backend import (
    META_KEY_LIMITS,
    META_KEY_RESOURCE,
    META_RESOURCE_LIMITS,
    META_RESOURCE_PAUSED,
    LiteLLMBackend,
)
from waldur_site_agent_litellm.client import LiteLLMBackendError

COMPONENTS = {"token_cost": {"measured_unit": "USD", "accounting_type": "limit"}}
SETTINGS = {
    "api_url": "https://litellm.example.com/",
    "api_token": "sk-master",
    "resource_backend_id_source": "slug",
}
STEM = "openwebui"
MINE = uuid.UUID(int=1)
OTHER = uuid.UUID(int=2)


def _make_backend(settings: Optional[dict] = None) -> LiteLLMBackend:
    with mock.patch("waldur_site_agent_litellm.backend.LiteLLMClient"):
        backend = LiteLLMBackend(dict(settings or SETTINGS), dict(COMPONENTS))
    backend.litellm_client = mock.MagicMock()
    backend.litellm_client.list_users.return_value = []
    backend.litellm_client.generate_key.return_value = {"key": "sk-new", "token": "h-new"}
    backend.litellm_client.block.return_value = True
    backend.litellm_client.unblock.return_value = True
    return backend


def _resource(resource_uuid: uuid.UUID = MINE, backend_id: str = "") -> SimpleNamespace:
    return SimpleNamespace(
        uuid=resource_uuid, name="Open WebUI", slug=STEM, backend_id=backend_id, limits=None
    )


def _serve(backend: LiteLLMBackend, *keys: dict) -> None:
    """List ``keys`` and answer ``/key/info`` with the same records."""
    by_token = {key["token"]: key for key in keys}
    backend.litellm_client.list_keys.return_value = list(keys)
    backend.litellm_client.get_key.side_effect = by_token.get


def _blocked_to(backend: LiteLLMBackend, blocked: bool) -> list:
    """Tokens of every ``/key/update`` that set ``blocked`` to ``blocked``."""
    return [
        call.args[0]
        for call in backend.litellm_client.update_key.call_args_list
        if call.args[1].get("blocked") is blocked
    ]


def _hand_made(alias: str, token: str, *, blocked: bool = False) -> dict:
    """A key an operator made on the proxy: no metadata from this plugin at all."""
    return {"key_alias": alias, "token": token, "blocked": blocked, "max_budget": None}


def _minted(alias: str, token: str, owner: uuid.UUID = MINE, *, blocked: bool = False) -> dict:
    return {
        "key_alias": alias,
        "token": token,
        "blocked": blocked,
        "metadata": {META_KEY_RESOURCE: owner.hex, META_RESOURCE_LIMITS: {}},
    }


def _legacy(alias: str, token: str, *, blocked: bool = False) -> dict:
    """A key minted before the ownership stamp existed: only the limit stamps."""
    return {
        "key_alias": alias,
        "token": token,
        "blocked": blocked,
        "metadata": {META_RESOURCE_LIMITS: {"token_cost": 10}},
    }


# --- the default ---------------------------------------------------------------


def test_a_new_resource_is_provisioned_under_its_uuid_by_default() -> None:
    backend = _make_backend({"api_url": "https://l.example.com", "api_token": "sk"})

    info = backend.create_resource_with_id(_resource(), STEM)

    assert info.backend_id == MINE.hex


def test_a_restore_keeps_the_slug_backend_id_under_the_default() -> None:
    backend = _make_backend({"api_url": "https://l.example.com", "api_token": "sk"})
    backend.litellm_client.list_keys.return_value = [_legacy(f"{STEM}-1", "h1")]

    info = backend.create_resource_with_id(_resource(backend_id=STEM), STEM)

    assert info.backend_id == STEM


# --- the create refusal (the issue's scenario) -----------------------------------


def test_a_create_named_after_a_hand_made_key_is_refused() -> None:
    backend = _make_backend()
    backend.litellm_client.list_keys.return_value = [_hand_made(f"{STEM}-1", "h-op")]

    with pytest.raises(LiteLLMBackendError) as raised:
        backend.create_resource_with_id(_resource(), STEM)

    # The orderer sees the error; the operator's alias is not theirs to learn.
    assert f"{STEM}-1" not in str(raised.value)
    assert "resource_backend_id_source: uuid" in str(raised.value)
    # Nothing is parked for the prune and mint that would follow.
    assert backend._provisioning is None
    assert backend._pending_limits is None
    backend.litellm_client.delete_keys.assert_not_called()


def test_a_create_over_another_resources_keys_is_refused() -> None:
    # Two resources of one project under project_slug with uniqueness checks off.
    backend = _make_backend()
    backend.litellm_client.list_keys.return_value = [_minted(f"{STEM}-1", "h1", OTHER)]

    with pytest.raises(LiteLLMBackendError):
        backend.create_resource_with_id(_resource(MINE), STEM)


def test_a_fresh_create_over_unstamped_plugin_keys_is_refused() -> None:
    # Pre-stamp keys of another resource that had the same slug.
    backend = _make_backend()
    backend.litellm_client.list_keys.return_value = [_legacy(f"{STEM}-1", "h1")]

    with pytest.raises(LiteLLMBackendError):
        backend.create_resource_with_id(_resource(), STEM)


def test_a_restore_over_its_own_pre_stamp_keys_goes_ahead() -> None:
    backend = _make_backend()
    backend.litellm_client.list_keys.return_value = [_legacy(f"{STEM}-1", "h1")]

    info = backend.create_resource_with_id(_resource(backend_id=STEM), STEM)

    assert info.backend_id == STEM


def test_a_restore_over_a_hand_made_key_is_still_refused() -> None:
    backend = _make_backend()
    backend.litellm_client.list_keys.return_value = [_hand_made(f"{STEM}-1", "h-op")]

    with pytest.raises(LiteLLMBackendError):
        backend.create_resource_with_id(_resource(backend_id=STEM), STEM)


def test_a_retried_create_over_its_own_residue_goes_ahead_and_prunes_it() -> None:
    backend = _make_backend()
    backend.litellm_client.list_keys.return_value = [
        _minted(f"{STEM}-1", "h1"),
        _minted(f"{STEM}-2", "h2"),
    ]

    backend.create_resource_with_id(_resource(), STEM)
    backend.prune_unknown_resource_keys(STEM, [f"{STEM}-2"])

    backend.litellm_client.delete_keys.assert_called_once_with(["h1"])


# --- the prune -----------------------------------------------------------------


def test_the_prune_never_deletes_a_key_the_plugin_did_not_mint() -> None:
    # Waldur holds nothing for the resource, which is what made the prune delete the
    # operator's key before.
    backend = _make_backend()
    backend.litellm_client.list_keys.return_value = [
        _hand_made(f"{STEM}-1", "h-op"),
        _minted(f"{STEM}-2", "h-residue"),
    ]

    backend.prune_unknown_resource_keys(STEM, [])

    backend.litellm_client.delete_keys.assert_called_once_with(["h-residue"])


def test_the_prune_keeps_another_resources_keys_while_provisioning() -> None:
    backend = _make_backend()
    backend._provisioning = (STEM, MINE.hex)
    backend.litellm_client.list_keys.return_value = [_minted(f"{STEM}-1", "h1", OTHER)]

    backend.prune_unknown_resource_keys(STEM, [])

    backend.litellm_client.delete_keys.assert_not_called()


# --- minting -------------------------------------------------------------------


def test_generated_keys_carry_the_resources_uuid() -> None:
    backend = _make_backend()
    backend.litellm_client.list_keys.return_value = []

    backend.create_resource_with_id(_resource(), STEM)
    minted = list(backend.generate_resource_keys(STEM, count=1))

    assert minted[0]["client_id"] == f"{STEM}-1"
    metadata = backend.litellm_client.generate_key.call_args.kwargs["metadata"]
    assert metadata[META_KEY_RESOURCE] == MINE.hex


def test_a_new_slot_skips_an_alias_someone_else_holds() -> None:
    # The proxy refuses a duplicate alias outright, owned or not.
    backend = _make_backend()
    backend.litellm_client.list_keys.return_value = [
        _minted(f"{STEM}-1", "h1"),
        _hand_made(f"{STEM}-2", "h-op"),
    ]

    key = backend.mint_resource_key(STEM, [f"{STEM}-1"], resource_uuid=str(MINE))

    assert key["client_id"] == f"{STEM}-3"
    # Dashed as Waldur sends it in a command, stamped in the hex form.
    metadata = backend.litellm_client.generate_key.call_args.kwargs["metadata"]
    assert metadata[META_KEY_RESOURCE] == MINE.hex


def test_a_hand_made_key_does_not_decide_whether_a_new_key_lands_blocked() -> None:
    # A blocked hand-made key in the pattern must not read as "the resource is paused".
    backend = _make_backend()
    backend.litellm_client.list_keys.return_value = [
        _hand_made(f"{STEM}-1", "h-op", blocked=True)
    ]

    backend.mint_resource_key(STEM, [], resource_uuid=MINE.hex)

    assert backend.litellm_client.generate_key.call_args.kwargs["blocked"] is False


def test_an_older_core_stamps_the_owner_its_siblings_carry() -> None:
    backend = _make_backend()
    backend.litellm_client.list_keys.return_value = [_minted(f"{STEM}-1", "h1")]

    backend.mint_resource_key(STEM, [f"{STEM}-1"])

    metadata = backend.litellm_client.generate_key.call_args.kwargs["metadata"]
    assert metadata[META_KEY_RESOURCE] == MINE.hex


# --- everything after: limits, pause, unblock, delete -------------------------------


def _mixed() -> list:
    return [_minted(f"{STEM}-1", "h-mine"), _hand_made(f"{STEM}-2", "h-op")]


def test_limits_are_written_only_onto_the_resources_own_keys() -> None:
    backend = _make_backend()
    backend.litellm_client.list_keys.return_value = _mixed()
    backend.litellm_client.get_key.return_value = None

    backend.set_resource_limits(STEM, {"token_cost": 40})

    tokens = [call.args[0] for call in backend.litellm_client.update_key.call_args_list]
    assert tokens == ["h-mine"]


def test_a_pause_blocks_only_the_resources_own_keys() -> None:
    backend = _make_backend()
    _serve(backend, *_mixed())

    backend.pause_resource(STEM)

    assert _blocked_to(backend, True) == ["h-mine"]


def test_a_restore_unblocks_only_the_resources_own_keys() -> None:
    backend = _make_backend()
    mine = _minted(f"{STEM}-1", "h-mine", blocked=True)
    mine["metadata"][META_RESOURCE_PAUSED] = True
    hand_made = _hand_made(f"{STEM}-2", "h-op", blocked=True)
    hand_made["metadata"] = {META_RESOURCE_PAUSED: True}
    _serve(backend, mine, hand_made)

    backend.restore_resource(STEM)

    assert _blocked_to(backend, False) == ["h-mine"]


def test_a_terminate_deletes_only_the_resources_own_keys() -> None:
    backend = _make_backend()
    backend.litellm_client.list_keys.return_value = [
        *_mixed(),
        _minted(f"{STEM}-3", "h-other", OTHER),
        _legacy(f"{STEM}-4", "h-legacy"),
    ]

    backend.delete_resource(_resource(backend_id=STEM))

    backend.litellm_client.delete_keys.assert_called_once_with(["h-mine", "h-legacy"])


def test_a_pre_stamp_key_is_still_the_resources() -> None:
    # Upgrading must not leave a resource's existing keys serving through a pause.
    backend = _make_backend()
    _serve(
        backend,
        _legacy(f"{STEM}-1", "h1"),
        {
            "key_alias": f"{STEM}-2",
            "token": "h2",
            "blocked": False,
            "metadata": {META_KEY_LIMITS: {}},
        },
    )

    backend.pause_resource(STEM)

    assert _blocked_to(backend, True) == ["h1", "h2"]


def test_a_resource_is_not_found_on_unclaimed_keys_alone() -> None:
    # Without a Waldur client nothing can tell a 1.0.7 key from a hand-made one.
    backend = _make_backend()
    backend.litellm_client.list_keys.return_value = [_hand_made(f"{STEM}-1", "h-old")]

    assert backend._pull_backend_resource(STEM) is None
    assert backend.list_resource_client_ids(STEM) == []

def test_a_per_key_delete_reaches_an_unstamped_key_waldur_names() -> None:
    # Reporting it gone while it keeps serving would leave a live credential Waldur
    # shows as revoked.
    backend = _make_backend()
    backend.litellm_client.list_keys.return_value = [_hand_made(f"{STEM}-1", "h-old")]

    backend.delete_resource_key(f"{STEM}-1", STEM)

    backend.litellm_client.delete_keys.assert_called_once_with(["h-old"])


def test_a_per_key_pause_reaches_an_unstamped_key_waldur_names() -> None:
    backend = _make_backend()
    backend.litellm_client.list_keys.return_value = [_hand_made(f"{STEM}-1", "h-old")]
    backend.litellm_client.get_key.return_value = None

    backend.pause_resource_key(f"{STEM}-1", STEM)

    assert backend.litellm_client.update_key.call_args.args[0] == "h-old"
    assert backend.litellm_client.update_key.call_args.args[1]["blocked"] is True


def test_slug_mode_requires_a_unique_backend_id_and_uuid_mode_does_not() -> None:
    assert _make_backend().requires_unique_backend_id is True
    uuid_backend = _make_backend({**SETTINGS, "resource_backend_id_source": "uuid"})
    assert uuid_backend.requires_unique_backend_id is False


# --- claiming the keys an older agent minted ---------------------------------------

KEYS_LIST = "waldur_site_agent_litellm.backend.marketplace_resource_api_keys_list"


def _waldur_key(client_id: str) -> SimpleNamespace:
    return SimpleNamespace(client_id=client_id, state="OK")


def _resource_with_limits() -> SimpleNamespace:
    resource = _resource(backend_id=STEM)
    resource.limits = SimpleNamespace(to_dict=lambda: {"token_cost": 40})
    resource.additional_properties = {}
    return resource


def test_the_limits_sync_stamps_the_bare_keys_waldur_holds_and_no_other() -> None:
    # A 1.0.7 agent minted keys with no metadata, the same as a hand-made one.
    backend = _make_backend()
    backend.litellm_client.list_keys.return_value = [
        _hand_made(f"{STEM}-1", "h-old"),
        _hand_made(f"{STEM}-9", "h-op"),
    ]
    backend.litellm_client.get_key.return_value = None

    with mock.patch(KEYS_LIST) as keys_list:
        keys_list.sync_all.return_value = [_waldur_key(f"{STEM}-1")]
        backend.sync_resource_limits(_resource_with_limits(), mock.sentinel.client)

    assert keys_list.sync_all.call_args.kwargs["resource_uuid"] == MINE.hex
    writes = backend.litellm_client.update_key.call_args_list
    tokens = [call.args[0] for call in writes]
    # Stamped first, then reconciled; the operator's key is neither.
    assert "h-op" not in tokens
    assert writes[0].args == ("h-old", {"metadata": {META_KEY_RESOURCE: MINE.hex}})
    assert writes[-1].args[0] == "h-old"
    assert writes[-1].args[1]["max_budget"] == 40


def test_the_limits_sync_asks_waldur_nothing_once_every_key_is_stamped() -> None:
    backend = _make_backend()
    backend.litellm_client.list_keys.return_value = [_minted(f"{STEM}-1", "h1")]
    backend.litellm_client.get_key.return_value = None

    with mock.patch(KEYS_LIST) as keys_list:
        backend.sync_resource_limits(_resource_with_limits(), mock.sentinel.client)

    keys_list.sync_all.assert_not_called()


def test_a_failed_waldur_listing_stamps_nothing_and_still_reconciles_owned_keys() -> None:
    backend = _make_backend()
    backend.litellm_client.list_keys.return_value = [
        _minted(f"{STEM}-1", "h-mine"),
        _hand_made(f"{STEM}-2", "h-bare"),
    ]
    backend.litellm_client.get_key.return_value = None

    with mock.patch(KEYS_LIST) as keys_list:
        keys_list.sync_all.side_effect = RuntimeError("waldur is down")
        backend.sync_resource_limits(_resource_with_limits(), mock.sentinel.client)

    tokens = [call.args[0] for call in backend.litellm_client.update_key.call_args_list]
    assert tokens == ["h-mine"]


def test_the_limits_sync_leaves_another_resources_keys_alone() -> None:
    backend = _make_backend()
    backend.litellm_client.list_keys.return_value = [
        _minted(f"{STEM}-1", "h-mine"),
        _minted(f"{STEM}-2", "h-other", OTHER),
    ]
    backend.litellm_client.get_key.return_value = None

    with mock.patch(KEYS_LIST):
        backend.sync_resource_limits(_resource_with_limits(), mock.sentinel.client)

    tokens = [call.args[0] for call in backend.litellm_client.update_key.call_args_list]
    assert tokens == ["h-mine"]


# --- claiming on pull and on terminate (the processor binds its Waldur client) -------


class _Proxy:
    """Just enough of the proxy for a claim to be read back: list, get, update, delete."""

    def __init__(self, *records: dict) -> None:
        self.records = {r["token"]: dict(r) for r in records}
        self.deleted: list = []

    def list_keys(self, prefix: str) -> list:
        return [dict(r) for r in self.records.values() if r["key_alias"].startswith(prefix)]

    def get_key(self, token: str) -> Optional[dict]:
        return dict(self.records[token]) if token in self.records else None

    def update_key(self, token: str, fields: dict) -> None:
        self.records[token].update(fields)

    def delete_keys(self, tokens: list) -> None:
        self.deleted.extend(tokens)
        for token in tokens:
            self.records.pop(token, None)

    def list_users(self) -> list:
        return []


def _bound(proxy: _Proxy) -> LiteLLMBackend:
    backend = _make_backend()
    backend.litellm_client = proxy  # type: ignore[assignment]
    backend.bind_waldur_client(mock.sentinel.client)
    return backend


def test_a_pull_claims_the_unstamped_keys_waldur_holds_and_finds_the_resource() -> None:
    proxy = _Proxy(_hand_made(f"{STEM}-1", "h-old"))
    backend = _bound(proxy)

    with mock.patch(KEYS_LIST) as keys_list:
        keys_list.sync_all.return_value = [_waldur_key(f"{STEM}-1")]
        info = backend.pull_resource(_resource(backend_id=STEM))

    assert info is not None
    assert proxy.records["h-old"]["metadata"] == {META_KEY_RESOURCE: MINE.hex}
    # Stamped before the status pass pauses by backend id alone.
    assert backend.list_resource_client_ids(STEM) == [f"{STEM}-1"]


def test_a_hand_made_key_does_not_make_a_restore_look_already_provisioned() -> None:
    # Otherwise the processor skips the create, and with it the refusal, and the
    # restored resource ends up with no keys.
    proxy = _Proxy(_hand_made(f"{STEM}-1", "h-op"))
    backend = _bound(proxy)

    with mock.patch(KEYS_LIST) as keys_list:
        keys_list.sync_all.return_value = []
        assert backend.pull_resource(_resource(backend_id=STEM)) is None

    with pytest.raises(LiteLLMBackendError):
        backend.create_resource_with_id(_resource(backend_id=STEM), STEM)
    assert "metadata" not in proxy.records["h-op"] or not proxy.records["h-op"]["metadata"]


def test_a_terminate_claims_and_deletes_the_keys_an_older_agent_minted() -> None:
    # A terminate can run before any membership pass, and nothing lists the resource
    # afterwards, so it is the last chance to revoke them.
    proxy = _Proxy(_hand_made(f"{STEM}-1", "h-old"), _hand_made(f"{STEM}-9", "h-op"))
    backend = _bound(proxy)

    with mock.patch(KEYS_LIST) as keys_list:
        keys_list.sync_all.return_value = [_waldur_key(f"{STEM}-1")]
        backend.delete_resource(_resource(backend_id=STEM))

    assert proxy.deleted == ["h-old"]
    assert "h-op" in proxy.records


def test_a_terminate_errs_when_waldur_cannot_say_whose_bare_keys_they_are() -> None:
    proxy = _Proxy(_minted(f"{STEM}-1", "h-mine"), _hand_made(f"{STEM}-2", "h-bare"))
    backend = _bound(proxy)

    with mock.patch(KEYS_LIST) as keys_list:
        keys_list.sync_all.side_effect = RuntimeError("waldur is down")
        with pytest.raises(LiteLLMBackendError):
            backend.delete_resource(_resource(backend_id=STEM))

    # Nothing is deleted: the order errs and the terminate is retried.
    assert proxy.deleted == []


def test_a_terminate_with_only_stamped_keys_asks_waldur_nothing() -> None:
    proxy = _Proxy(_minted(f"{STEM}-1", "h-mine"))
    backend = _bound(proxy)

    with mock.patch(KEYS_LIST) as keys_list:
        backend.delete_resource(_resource(backend_id=STEM))

    keys_list.sync_all.assert_not_called()
    assert proxy.deleted == ["h-mine"]


# --- calls that carry the resource UUID (two offerings on one proxy) ----------------


def test_a_pause_with_the_resources_uuid_leaves_another_offerings_keys_alone() -> None:
    # Two slug offerings on one proxy, each with a resource named "team": Waldur's
    # uniqueness check sees one offering only.
    backend = _make_backend()
    _serve(backend, _minted(f"{STEM}-1", "h-mine"), _minted(f"{STEM}-2", "h-other", OTHER))

    backend.pause_resource(STEM, resource_uuid=str(MINE))

    assert _blocked_to(backend, True) == ["h-mine"]


def test_limits_with_the_resources_uuid_leave_another_offerings_keys_alone() -> None:
    backend = _make_backend()
    backend.litellm_client.list_keys.return_value = [
        _minted(f"{STEM}-1", "h-mine"),
        _minted(f"{STEM}-2", "h-other", OTHER),
    ]
    backend.litellm_client.get_key.return_value = None

    backend.set_resource_limits(STEM, {"token_cost": 40}, resource_uuid=MINE.hex)

    tokens = [call.args[0] for call in backend.litellm_client.update_key.call_args_list]
    assert tokens == ["h-mine"]


def test_a_key_minted_from_a_dashed_uuid_is_found_by_the_hex_one() -> None:
    # Waldur sends the UUID dashed in a key command and bare on a resource.
    proxy = _Proxy()

    def generate_key(alias: str, **kwargs: object) -> dict:
        proxy.records["h-new"] = {
            "key_alias": alias,
            "token": "h-new",
            "metadata": kwargs["metadata"],
        }
        return {"key": "sk-new"}

    proxy.generate_key = generate_key  # type: ignore[attr-defined]
    backend = _make_backend()
    backend.litellm_client = proxy  # type: ignore[assignment]

    backend.mint_resource_key(STEM, [], resource_uuid=str(MINE))

    assert backend.list_resource_client_ids(STEM) == [f"{STEM}-1"]
    assert list(backend._resource_keys(STEM, MINE.hex)) == [f"{STEM}-1"]


def test_a_strict_pull_raises_when_the_claim_fails() -> None:
    backend = _bound(_Proxy())
    backend.litellm_client = mock.MagicMock()
    backend.litellm_client.list_keys.side_effect = LiteLLMBackendError("proxy down")

    with mock.patch.object(backend, "strict_pull_requested", return_value=True):
        with pytest.raises(LiteLLMBackendError):
            backend.pull_resource(_resource(backend_id=STEM))


def test_a_resource_is_not_found_on_another_offerings_keys() -> None:
    backend = _make_backend()
    backend.litellm_client.list_keys.return_value = [_minted(f"{STEM}-1", "h-other", OTHER)]

    assert backend.pull_resource(_resource(MINE, backend_id=STEM)) is None
    assert backend.pull_resource(_resource(OTHER, backend_id=STEM)) is not None


def test_a_terminate_deletes_a_key_waldur_holds_even_when_its_stamp_cannot_be_written() -> None:
    class _NoUpdates(_Proxy):
        def update_key(self, token: str, fields: dict) -> None:
            raise LiteLLMBackendError("proxy 500 on /key/update")

    proxy = _NoUpdates(_hand_made(f"{STEM}-1", "h-old"))
    backend = _bound(proxy)

    with mock.patch(KEYS_LIST) as keys_list:
        keys_list.sync_all.return_value = [_waldur_key(f"{STEM}-1")]
        backend.delete_resource(_resource(backend_id=STEM))

    # Deleting needs no stamp; Waldur's word is enough.
    assert proxy.deleted == ["h-old"]


def test_a_key_update_reads_the_pause_from_its_own_resources_keys_only() -> None:
    # Our resource is paused; another offering's resource under the same backend id is
    # live. Reading its live key as a sibling would unblock ours.
    proxy = _Proxy(
        _minted(f"{STEM}-1", "h-mine", MINE, blocked=True),
        _minted(f"{STEM}-2", "h-other", OTHER, blocked=False),
    )
    backend = _bound(proxy)
    backend._key_holders = lambda *a, **k: {}  # type: ignore[method-assign]
    backend._holder_chat_spend = lambda *a, **k: {}  # type: ignore[method-assign]

    backend.update_resource_key(f"{STEM}-1", STEM, limits=None, allowed_models=None)

    assert proxy.records["h-mine"]["blocked"] is True
