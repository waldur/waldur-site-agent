# Upgrading the SLURM Plugin

This page covers SLURM-specific considerations when upgrading `waldur-site-agent-slurm`.
Read the [general upgrade guide](../../../docs/upgrading.md) first.

## Required `backend_settings` keys

The full list of keys, with defaults, is the
[`backend_settings` reference](../README.md#backend_settings-reference) in the
plugin README. Four keys are required: `default_account`, `customer_prefix`,
`project_prefix` and `allocation_prefix`.

A missing required key does **not** stop the agent from starting: plugin schema
validation only logs `Plugin schema validation failed for slurm settings: …`
and continues. The agent then fails later, when it first needs the key — for
example when creating an account or running `waldur_site_diagnostics`. Check
the agent log for that warning after upgrading, and read the
[CHANGELOG](../../../CHANGELOG.md) for new keys before upgrading.

`cluster_name` is optional in CLI mode and required in REST mode. It must be a
cluster SLURM knows (`sacctmgr list cluster`); `waldur_site_diagnostics` fails
when it is not. By convention it matches the offering's `backend_id` in Waldur.

## `preserve_unmanaged_backend_users`

Offering-level (not `backend_settings`). Default `false`: membership sync
removes every backend user who is not on the Waldur resource team.

Set to `true` if the service provider also adds users locally on a
Waldur-managed allocation (for example people who cannot get an offering user
because of identity-document policy). Then:

- users Waldur has **ever** known as offering users of this offering (any
  state, including `DELETED` / `REQUESTED_DELETION` and restricted) are
  removed once they leave the team;
- accounts Waldur has **never** seen are kept.

Applies to every local-username backend (SLURM, MOAB, MUP, OKD, Harbor, …).
Ignored for Waldur-to-Waldur federation (identity-bridge).

Remaining gaps — all of which leave the user in place, not remove them:

- an offering user hard-deleted in Waldur (API delete, deleting the user
  account, remote-offering sync);
- offering users hidden from the agent's token by
  `ENFORCE_USER_CONSENT_FOR_OFFERINGS` consent filtering.

If the agent cannot fetch the unfiltered offering-user list in a cycle, it only
removes users still present in the regular offering-user list for that cycle and
logs the deferred removals at ERROR; departed and restricted users stay on the
cluster until the list can be fetched again.

<!-- docs-check: skip -->

```yaml
offerings:
  - name: "Example SLURM Offering"
    preserve_unmanaged_backend_users: true
```

## `default_account_policy`

Controls which account is passed as `DefaultAccount=` when the agent creates a
user→account association (`sacctmgr add user …`). The default account is where a
user's jobs charge when they submit without an explicit `-A`/`--account`.

- **`common`** (default) — `DefaultAccount=<default_account>` on every
  association. Stable: always references the configured, backend-verified
  account.
- **`individual`** — `DefaultAccount=<resource_id>` (the per-resource account).
  Keeps users off the org-wide root by default, **but** when that resource is
  terminated and its account deleted, the user's `DefaultAccount` dangles and
  SLURM rejects their job submissions until an operator repairs it.
- **`none`** — the agent does not manage the default: `DefaultAccount=` is
  omitted entirely and slurmdbd's own rule applies. That rule makes a brand-new
  user's **first association their default** (`as_mysql_assoc.c`), so with this
  policy a new user's default is whichever resource the agent happened to add
  first — an empty `DefaultAccount` is not a reachable state once any
  association exists. For an existing user whose prior default account was
  deleted, the stale default is left unchanged (they may be unable to submit
  until repaired).

`common` is the safe default and is what most deployments should use. Only switch
to `individual` or `none` if you understand the dangling-`DefaultAccount` failure
modes above and have an operational process to handle them. An invalid value
(e.g. a typo) raises an error at agent startup rather than silently falling back
to `common`.

Whatever the policy, the agent moves a default out of the way before it drops
the association carrying it: slurmdbd refuses to remove a user's *default*
association while the user keeps others (`as_mysql_remove_assocs`), so the
default is re-pointed at one of the remaining accounts first. This applies both
when a single user leaves a resource and when a whole account is terminated and
all of its users are removed. When the association being dropped is the user's
last one, the user record goes with it, as `sacctmgr remove user` does.

## QoS configuration

QoS state is driven by the `paused` and `downscaled` flags set by Waldur Mastermind
(via policy or manual action). The agent maps these flags to SLURM QoS names:

```yaml
backend_settings:
  qos_default: "normal"      # Applied when resource is active
  qos_downscaled: "low"      # Applied when Mastermind sets downscaled=true
  qos_paused: "pause"        # Applied when Mastermind sets paused=true
```

Optional per-account QoS creation during resource provisioning is available via
`qos_management`:

```yaml
backend_settings:
  qos_management:
    enabled: true
    # Opt-in; both default false so existing enabled-only configs are unchanged.
    # skip_qos_swap: true         # pause/downscale/restore use GrpSubmitJobs, never set qos=
    # apply_limits_to_qos: true   # GrpTRESMins on the QoS (requires enabled + skip_qos_swap)
    # ...other QoS management keys
```

`skip_qos_swap` cannot be combined with `qos_default` / `qos_paused` /
`qos_downscaled` — `SlurmBackend` construction raises `BackendError` (plugin
schema validation alone is soft-fail and only logs a warning). Drop those keys
on the offering that uses `skip_qos_swap`.

**Trade-off:** with `skip_qos_swap`, Waldur `paused` / `downscaled` no longer change
the account QoS list. Instead the agent sets `GrpSubmitJobs=0` (block new
submissions) and clears it with `GrpSubmitJobs=-1` on restore — the same
orthogonal lever used by QoS enforcement. Budget exhaustion is still enforced by
`DenyOnLimit` on the dedicated QoS when `apply_limits_to_qos` is also on. This is
compatible with QoS enforcement: enabling both does not silently disable pause.

**`apply_limits_to_qos` prerequisites:**

- Requires `enabled` and `skip_qos_swap`. Misconfiguration
  (`apply_limits_to_qos` without `enabled`) is rejected at backend construction —
  otherwise the agent would write GrpTRESMins to a QoS that was never created
  and SLURM would silently leave the allocation uncapped.
- The agent creates a QoS with the **same name as the allocation account** and
  writes `GrpTRESMins` there. Do not enable this on an offering where a QoS with
  that name already exists and is shared across accounts — creation is skipped when
  the name exists; GrpTRESMins is still written, but `RawUsage` is **not** reset
  on collision (only on a freshly created QoS).
- When `backend_components` use `target_components` (one Waldur component mapped to
  several SLURM TRES, e.g. `node_hours` → `billing` + `gres/gpu`), pushing limits
  **from Waldur to SLURM** works. Pulling limits **from SLURM back into Waldur**
  during periodic sync does not yet reverse-map multi-target caps — the sync step
  no-ops and Waldur keeps the limits from the order. **Usage reporting (`sacct`) is
  unaffected**; only the limit echo is incomplete until a single reverse source is
  configured (follow-up).

### Accounts with a `DefaultQOS`

slurmdbd requires every association's effective DefaultQOS to be in its
effective QoS list and rolls back any `sacctmgr modify` that would break that
(`These associations don't have access to their default qos`). The
pause/downscale/restore swap reads the account's current default and, when it
is set and not in the new list, writes `qos=<x> defaultqos=<x>` in one command.
Accounts without a DefaultQOS are handled exactly as before (`qos=<x>` only);
no configuration change is needed.

The agent only writes the *account-level* default. A user association that
carries its own explicit DefaultQOS outside the new list still makes slurmdbd
reject the swap — the error lists the offending `U = <user>` rows. Either clear
those user-level defaults so they inherit the account's, or move them by hand:

```bash
sacctmgr modify user where account=<acct> cluster=<cluster> set defaultqos=<qos_paused>
```

## Account hierarchy and `sync_resource_project`

When a project is moved to a different customer in Waldur, the SLURM account's parent
must be updated to reflect the new customer account. The agent handles this via
`sync_resource_project`, called at:

- **Polling mode**: every `order_process` or `membership_sync` cycle.
- **Event-process (STOMP) mode**: on incoming `RESOURCE` events, and periodically every
  reconciliation interval. Mastermind also pushes a `RESOURCE` event immediately when a
  project moves, so the hierarchy is corrected without waiting for the next cycle.

`sync_resource_project` is skipped when `parent_account` is set (flat hierarchy).

## Validating after upgrade

[What a Waldur resource looks like in SLURM](account-layout.md) describes the objects to
expect, with commands to check them; its [Earlier versions](account-layout.md#earlier-versions)
section lists what each release changed in them.

### Run diagnostics

`waldur_site_diagnostics` calls `SlurmBackend.diagnostics()`, which prints the configured
prefixes, `default_account`, and SLURM version, and returns an error if `sinfo` is
unreachable:

```bash
waldur_site_diagnostics -c /etc/waldur/waldur-site-agent-config.yaml 2>&1 | grep -E "SLURM|slurm|ERROR"
```

A healthy output looks like:

```text
SLURM customer prefix          = hpc_c_
SLURM project prefix           = hpc_p_
SLURM allocation prefix        = hpc_a_
SLURM default account          = root
Slurm version: slurm 23.11.4
```

### Verify account hierarchy for recently moved projects (STOMP mode)

If any project was moved between customers while the agent was not running or
was on an older version, the SLURM account parent may be stale. Trigger a sync
by restarting the agent or waiting for one reconciliation interval.

To check a specific account's parent directly (the account row is the one with
an empty `User`; `sacctmgr show account` does not report `ParentName`):

```bash
sacctmgr show assoc where account=<allocation_account> format=Account,ParentName,User -P
```

### Confirm QoS names exist in SLURM

If you use `qos_downscaled` or `qos_paused`, verify the referenced QoS objects
exist in the cluster:

```bash
sacctmgr show qos format=Name -P
```

A QoS name in `backend_settings` that does not exist in SLURM will cause the
downscale or pause action to fail with a `BackendError`.

## Filesystem quotas

If you use `homedir_quota` or `project_directory` (Lustre/CephFS/XFS quotas), no
migration steps are required — quota configuration is read fresh on each resource
creation or user add. After upgrading, run diagnostics and create a test resource to
confirm quota-setting commands succeed.

See [SLURM Storage Quotas](../../../docs/slurm-storage-quotas.md) for full configuration reference.
