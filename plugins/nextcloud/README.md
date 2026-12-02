# waldur-site-agent-nextcloud

Nextcloud plugin for [Waldur Site Agent](https://github.com/waldur/waldur-site-agent).

Users purchase storage plans in Waldur and automatically receive access to a shared
Nextcloud Group Folder. Login is via Keycloak OIDC.

## At a glance

| Entry point | Group | Role |
|---|---|---|
| `nextcloud` | `waldur_site_agent.backends` | order processing, membership sync, reporting |

**Modes:** `order_process`, `membership_sync`, `report`, `event_process` (recommended).

| Operation | Behaviour |
|---|---|
| Create resource | Nextcloud group and Group Folder with the ordered quota |
| Terminate resource | Deletes the Group Folder and the group |
| Update limits | Sets the Group Folder quota |
| Add / remove members | Adds / removes users in the Nextcloud group |
| Pause | Sets the folder quota to 0 |
| Downscale | Sets the folder quota to 1 GiB |
| Restore | **No-op** — returns `False`; the quota comes back with the next limit update |
| Usage reporting | Group Folder bytes used |

The table describes the default `group_folder` mode; see [Personal storage](#personal-storage)
for the `personal` mode.

## How it works

- Each Waldur resource → a Nextcloud **Group** + **Group Folder** (with quota from the plan)
- Users added to the resource → added to the Nextcloud group → can access the folder
- Usage is reported as Group Folder bytes used

## Personal storage

With `resource_mode: personal` a resource sells personal storage instead of a shared folder:
**each member** of the project gets the ordered amount on top of their own Nextcloud space. No
Group Folder is made; a group named like in the default mode records which users the resource
covers. Set the mode for the whole offering, or per plan with `plan_resource_modes` (keyed by
plan UUID or plan name), so one offering can sell both:

```yaml
    backend_settings:
      resource_mode: group_folder        # offering default
      plan_resource_modes:
        "Free": personal                 # plan name
        "11112222-3333-4444-5555-666677778888": personal   # or plan UUID
      personal_base_quota_gb: 5          # = Nextcloud's default quota; purchases come on top
      personal_quota_on_removal: default # quota of a user no personal resource covers any more
```

Personal storage is **additive**. A user's quota is

> `personal_base_quota_gb` + the per-member amount of every active personal resource that covers them

so a user in three projects that each bought 10 GiB gets base + 30 GiB. Each personal group
records its share in its display name (for example `Personal storage 10 GiB per member
(waldur: 10737418240 active)`), so the agent computes the quota from Nextcloud alone and every
resource sees the others. Nextcloud's default quota cannot be read over the API, so set
`personal_base_quota_gb` to it (diagnostics warns when it is unset in personal mode). A user
with no personal share left gets `personal_quota_on_removal` (`default`: Nextcloud's default
quota); a user whose shares are all paused gets the base (`default` without one), never
`personal_quota_on_removal`, so a pause cannot give an unlimited quota. A purchase only ever
comes on top of the default. Do not rename the personal groups in Nextcloud:
the share is in the name. A renamed group counts as no share until the next limit sync writes
the name back.

| Operation | Behaviour (personal) |
|---|---|
| Create resource | Nextcloud group with the share in its name, no folder; members get base + their shares |
| Terminate resource | Members lose this share (others still count), then the group is deleted |
| Update limits | New per-member amount; every member's quota is recomputed |
| Add member | Creates the account if missing, sets base + shares, adds them to the group |
| Remove member | Takes this share away, then removes them from the group |
| Pause / Downscale / Restore | This share counts 0 / at most 1 GiB / in full; others unaffected |
| Usage reporting | `storage`: used bytes (informational); `storage_billed`: GB-days of share × members |

To bill what was ordered for every member, give the offering a usage component
`storage_billed` priced **per GB-day**, and keep `storage` (the GB per member the buyer orders)
at price 0:

```yaml
    backend_components:
      storage:        {measured_unit: GB, accounting_type: limit, label: Storage per member, unit_factor: 1}
      storage_billed: {measured_unit: GB-days, accounting_type: usage, label: Storage billed,
                       unit_factor: 1, accrual_unit: day}   # "hour" for a GB-hour price
```

`storage_billed` is accrued, the way Waldur bills OpenStack usage: each reporting pass adds the
per-member amount × the current number of members (0 while paused) × the time since the previous
pass to the month's total. A member who joins on the 20th, or a pause that starts on the 25th,
therefore counts only for the days it lasted. The total and the moment it was accrued to are kept
in the description of Waldur's usage row, so restarts and retries count nothing twice (see
`waldur_site_agent/common/usage_accrual.py`). A month of 10 GiB for 3 members is 30 × 30 = 900
GB-days, so a price of 0.10 per GB and month is about 0.0033 per GB-day.

A quota can only be set on an existing account, so personal resources always create the
Nextcloud account of a user who has not logged in yet, whatever `preprovision_users` says; the
OIDC prerequisites for pre-created accounts above, and `oidc_provider_id`, therefore apply. If
the quota cannot be set, the user is left out of the group and membership sync tries again. A
share is taken away before the user leaves the group, so a failure is retried too. A quota is
only ever set on an account of `user_oidc`; an account of another backend with the same name (a
local one, say) is left alone and logged. Termination recomputes every member before the group
is deleted, and stops (to be retried) if any of them fails. The agent owns the quota of the
`user_oidc` accounts it covers: a quota set by hand on such an account is overwritten. The Group
Folders app is not needed for personal resources.

The mode is fixed when a resource is created and kept in its backend ID (`personal:<group>`
instead of a folder ID), so changing these settings later never turns an existing folder into
personal storage or the other way round.

## Prerequisites

The [setup guide](docs/setup/index.md) walks through the whole integration — Keycloak client,
Nextcloud, the Waldur offering and the agent — with screenshots.

Install and enable in Nextcloud admin:

- **User OIDC** app (`user_oidc`) — configure to point at your Keycloak realm
- **Team folders** app (`groupfolders`, called Group Folders before Nextcloud 31)

**Rate limit on quota changes.** Nextcloud allows each user 50 calls of the user-edit endpoint
per 10 minutes (`provisioning_api` `editUser`, Nextcloud 31-35), and the agent makes all its
quota changes as its one admin. The agent skips quotas that are already right, but a limit change
on a large personal resource, or many new members at once, can still exceed it: Nextcloud then
answers HTTP 429. A resource's new share is recorded in its group name only once every member has
it, so the change stays pending and membership sync carries on with it on the next cycle. Raise the
limit for that endpoint only:

```php
'ratelimit_overwrite' => [
  'provisioning_api.users.edituser' => ['user' => ['limit' => 2000, 'period' => 600]],
],
```

In the OIDC provider settings, set the user ID attribute to `preferred_username`
(matches the Keycloak username that the site-agent uses when calling the OCS API),
and turn off "unique user id". With it on, `user_oidc` stores each user under a
hash of the provider id and subject, and the usernames the agent sends match no one.

The usernames the agent sends are the offering usernames, so the offering's username
generation policy must produce the Keycloak `preferred_username` (usually "Waldur username"),
and "Enable automatic creation of offering users" must be on.

When `preprovision_users` is enabled, the agent creates accounts through
`user_oidc`'s provisioning API (`POST /ocs/v2.php/apps/user_oidc/api/v1/user`,
**user_oidc 6.1.0 or newer**), not core `POST /cloud/users`. The account belongs
to the OIDC provider: no password (login cannot bypass the identity provider and
its MFA), no welcome email, no password reset. The user's first OIDC login lands
in the same account, because `user_oidc` looks users up by provider and uid claim
value in both cases. Set `oidc_provider_id` to the provider's numeric id:

```bash
occ user_oidc:provider    # the "id" column of your Keycloak provider
```

`user_oidc` does not check that id: for an unknown provider, or with "unique user id"
on, it creates the account under a sha256 hash, which the agent could add to the group
but never remove again. The agent therefore reads the provider from user_oidc's admin
listing before pre-provisioning and pre-provisions nobody while the provider is missing
or has "unique user id" on (re-checked on every sync, so no restart is needed after the
fix). If an account still comes back under another uid, it is not added to the group and
the error names the stray account to delete. `waldur_site_diagnostics` runs the same check.

With "unique user id" off, a Keycloak user whose username equals a local Nextcloud account
logs in as that account. Turn off soft auto-provisioning, and with `preprovision_users`
consider letting only the agent create accounts:

```bash
occ config:system:set user_oidc soft_auto_provision --value=false --type=boolean
occ config:system:set user_oidc disable_account_creation --value=true --type=boolean
```

Until a user's first login, the display name and email of a pre-provisioned account are
the ones Waldur holds; the login replaces them with the Keycloak claims mapped in the
provider settings.

The admin account in `admin_username` must be a Nextcloud admin (the provisioning
endpoint and the provider listing are admin-only).

## Configuration example

```yaml
offerings:
  - name: "Nextcloud Storage"
    waldur_api_url: "https://waldur.example.com/api/"
    waldur_api_token: "<site agent api token>"
    waldur_offering_uuid: "<offering uuid>"
    backend_type: "nextcloud"
    order_processing_backend: "nextcloud"
    membership_sync_backend: "nextcloud"
    reporting_backend: "nextcloud"
    # STOMP is strongly recommended for Nextcloud.  On event-based deployments
    # the agent retries the team-member fetch to avoid a race where the
    # create-order event arrives before Waldur commits the initial membership.
    stomp_enabled: true
    # stomp_membership_sync_enabled: false  # uncomment to keep HTTP polling for
    #                                       # membership sync even with STOMP on
    backend_settings:
      nextcloud_url: "https://nextcloud.example.com"
      admin_username: "admin"
      admin_password: "<nextcloud admin or app password>"
      group_prefix: "waldur-"          # prefix for auto-created groups
      default_storage_quota_gb: 25     # fallback if plan has no storage limit (GiB)
      allow_resharing: false           # allow users to reshare folder contents
      preprovision_users: false        # create Nextcloud accounts before first login
      oidc_provider_id: 1              # user_oidc provider id; required with preprovision_users
    backend_components:
      storage:
        # Quota values are in GiB (1 GiB = 1024³ bytes), consistent with how
        # Nextcloud labels storage in its UI.
        measured_unit: "GiB"
        accounting_type: "limit"
        label: "Storage"
        unit_factor: 1
```

### Backend settings reference

| Key | Default | Description |
|-----|---------|-------------|
| `nextcloud_url` | *(required)* | Base URL of the Nextcloud instance |
| `admin_username` | *(required)* | Admin account for OCS API calls |
| `admin_password` | *(required)* | Admin password or app password |
| `group_prefix` | `"waldur-"` | Prefix prepended to every auto-created group name |
| `default_storage_quota_gb` | `25` | Fallback quota (GiB) when the Waldur plan has no storage limit |
| `allow_resharing` | `false` | If `false`, group members cannot reshare folder contents |
| `preprovision_users` | `false` | Create accounts via user_oidc before the group add (purchase before first login) |
| `oidc_provider_id` | — | user_oidc provider id (`occ user_oidc:provider`); for `preprovision_users` and `personal` |
| `resource_mode` | `"group_folder"` | `group_folder` (shared folder) or `personal` (members' personal quota) |
| `plan_resource_modes` | `{}` | Mode per plan, keyed by plan UUID or plan name; overrides `resource_mode` |
| `personal_base_quota_gb` | `0` | Quota every user has without personal storage (GiB); purchases come on top |
| `personal_quota_on_removal` | `"default"` | Quota of a user no personal resource covers: bytes, `default` or `none` |

The agent does not expand `${VAR}` references in its configuration file; write the values
in, or generate the file from a template at deploy time. The settings are validated by
`waldur_site_agent_nextcloud.schemas.NextcloudBackendSettingsSchema`; a misspelt or missing
required key is logged as a warning when the agent loads its configuration, and the backend
refuses to start without the required ones. The backend also requires a `storage` component
with `accounting_type: limit`.

### STOMP settings reference

| Key | Default | Description |
|-----|---------|-------------|
| `stomp_enabled` | `false` | Enable STOMP event-driven processing |
| `stomp_membership_sync_enabled` | `null` | Inherits `stomp_enabled`. Set `false` to keep HTTP polling for membership. |

#### `team_fetch_attempts` (backend-level, non-configurable)

The Nextcloud backend sets `team_fetch_attempts = 4` internally.
On order-processing paths (including STOMP create-order events) the event can
arrive before Waldur has committed the initial team membership row.  The agent
retries the team-member fetch up to 4 times (with a 3 s delay between
attempts) if the list comes back empty.  Other backends default to 1 (no
retry); this higher value is specific to Nextcloud's create-order path.

Note: the retry only helps when the team is entirely absent.  A non-empty
but stale team (new member not yet committed) breaks on the first attempt.

## Tests

```bash
cd plugins/nextcloud && uv run pytest tests/
```
