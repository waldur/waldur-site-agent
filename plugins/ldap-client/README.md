# LDAP client for Waldur Site Agent plugins

A shared library, not a backend: it registers no entry point. It wraps `ldap3`
with the POSIX user and group operations the LDAP-aware plugins share — search,
UID/GID allocation, group lifecycle, adding and removing group members.

Used by:

- [`waldur-site-agent-ldap`](../ldap/README.md) — username provisioning
- [`waldur-site-agent-ldap-roles`](../ldap-roles/README.md) — group membership
  driven by Waldur resource and resource-project roles
- [`waldur-site-agent-slurm`](../slurm/README.md) — the SLURM backend's LDAP
  integration, installed with the `ldap` extra (`waldur-site-agent-slurm[ldap]`)

The connection settings live in each plugin's `ldap:` block; the
[LDAP plugin README](../ldap/README.md#configuration) describes them.

## Transport security

The client binds with `bind_dn` and `bind_password` on every connection. With
`use_starttls: true` it upgrades an `ldap://` connection to TLS before the bind,
so the credentials never cross the network in cleartext, and a failed StartTLS
aborts the connection without binding. An `ldaps://` connection is encrypted
from the start, so `use_starttls` has no effect there. For any server that isn't on the local
host, use either an `ldaps://` URI or `ldap://` with `use_starttls: true`.

## Tests

```bash
cd plugins/ldap-client && uv run pytest tests/
```

The live tests need an LDAP server and are skipped without one.
