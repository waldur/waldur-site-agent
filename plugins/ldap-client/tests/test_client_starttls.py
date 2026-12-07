"""Order of StartTLS and bind in LdapClient._connect.

The network calls on ldap3's Connection are patched out, so these record what
the client asks for without a server.
"""

from unittest.mock import patch

import pytest
from ldap3 import Connection
from ldap3.core.exceptions import LDAPStartTLSError
from ldap3.strategy.sync import SyncStrategy
from waldur_site_agent_ldap_client import LdapClient

from waldur_site_agent.backend.exceptions import BackendError


def make_client(use_starttls, uri="ldap://ldap.example.com"):
    return LdapClient(
        {
            "uri": uri,
            "bind_dn": "cn=admin,dc=example,dc=com",
            "bind_password": "secret",
            "base_dn": "dc=example,dc=com",
            "use_starttls": use_starttls,
        }
    )


@pytest.fixture
def calls():
    """Patch the network calls and record their order."""
    recorded = []
    result = {"start_tls": True}

    def fake_open(strategy, reset_usage=True, read_server_info=True):
        recorded.append("open")
        strategy.connection.closed = False

    def fake_start_tls(conn, read_server_info=True):
        recorded.append("start_tls")
        if isinstance(result["start_tls"], Exception):
            raise result["start_tls"]
        return result["start_tls"]

    def fake_bind(conn, read_server_info=True, controls=None):
        recorded.append("bind")
        conn.bound = True
        return True

    def fake_unbind(conn, controls=None):
        recorded.append("unbind")
        conn.closed = True
        return True

    with (
        patch.object(SyncStrategy, "open", autospec=True, side_effect=fake_open),
        patch.object(Connection, "start_tls", autospec=True, side_effect=fake_start_tls),
        patch.object(Connection, "bind", autospec=True, side_effect=fake_bind),
        patch.object(Connection, "unbind", autospec=True, side_effect=fake_unbind),
    ):
        yield recorded, result


def test_starttls_happens_before_bind(calls):
    recorded, _ = calls
    make_client(use_starttls=True)._connect()
    assert recorded == ["open", "start_tls", "bind"]


def test_failed_starttls_aborts_without_bind(calls):
    recorded, result = calls
    result["start_tls"] = False
    with pytest.raises(BackendError):
        make_client(use_starttls=True)._connect()
    assert "bind" not in recorded


def test_without_starttls_binds_on_plain_connection(calls):
    recorded, _ = calls
    make_client(use_starttls=False)._connect()
    assert recorded == ["open", "bind"]


def test_rejected_starttls_aborts_without_bind(calls):
    # A server that refuses the extended operation, or a failed handshake,
    # raises from start_tls rather than returning False.
    recorded, result = calls
    result["start_tls"] = LDAPStartTLSError("start_tls failed")
    with pytest.raises(BackendError):
        make_client(use_starttls=True)._connect()
    assert "bind" not in recorded


def test_ldaps_skips_starttls(calls):
    recorded, _ = calls
    make_client(use_starttls=True, uri="ldaps://ldap.example.com")._connect()
    assert recorded == ["open", "bind"]
