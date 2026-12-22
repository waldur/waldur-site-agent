# What a Waldur resource looks like in SLURM

Use this page to check a SLURM offering by hand. It covers what the agent should have
created in slurmdbd for one Waldur resource, how each value is derived, and the
read-only commands that show it. Everything here comes from the plugin's code in CLI
mode, and the outputs were captured on SLURM 25.11 with the agent creating the objects.
REST mode creates the same objects through slurmrestd; where it differs, the page says so.

The page describes the agent's `main` branch, which will be released as 1.0.9. Accounts
keep the shape the version that created them gave them, so a cluster that has run the
agent for a while holds objects from several versions. Where an earlier release did
something differently, a **Before** note says so; [Earlier versions](#earlier-versions)
lists every difference by release.

The agent never keeps state of its own. What slurmdbd holds is the state, and the
membership sync reads part of it back into Waldur (see [Limits](#limits)).

## The worked example

Settings (the defaults are left out):

```yaml
backend_settings:
  default_account: "root"
  customer_prefix: "hpc_"
  project_prefix: "hpc_"
  allocation_prefix: "hpc_"
  cluster_name: "demo"
  qos_default: "normal"
  qos_paused: "paused"
backend_components:
  cpu:
    measured_unit: "k-Hours"
    unit_factor: 60000
    accounting_type: "limit"
  mem:
    measured_unit: "GB-Hours"
    unit_factor: 61440
    accounting_type: "limit"
```

The Waldur resource:

- Organization **Example University**, slug `example-uni`
- Project **Genomics lab**, slug `genomics`
- Resource **Genome assembly 2026**, slug `genome-assembly-2026`, UUID
  `0a1b2c3d-4e5f-4071-8293-a4b5c6d7e8f9`
- Limits `cpu=100` (k-Hours) and `mem=50` (GB-Hours)
- Project members `alice` and `bob`, who have offering usernames

With `cluster_name` set, add `cluster=<name>` to the `sacctmgr` commands below that read
associations or users, and `--cluster=<name>` to `sacct` and `sshare`. The agent scopes
its own `sacctmgr`, `sacct` and `scancel` commands the same way (it never runs `sshare`).
Without the filter, a slurmdbd that serves several clusters shows rows for all of them.
Account records are not per cluster: `sacctmgr show account … cluster=<name>` asks for
`withassoc` and aborts, and with `-i` (as the agent runs it) it ignores the filter, so
leave it out there.

## Account names

| Account | Name | Example |
|---------|------|---------|
| Customer | `customer_prefix` + organization slug | `hpc_example-uni` |
| Project | `project_prefix` + project slug | `hpc_genomics` |
| Allocation | `allocation_prefix` + resource slug, lowercased | `hpc_genome-assembly-2026` |

The allocation account name is the resource's **backend ID** in Waldur (Resource →
Details, or `backend_id` in the API). Every command below is keyed on it. Start from
the backend ID, not from the resource name: the name can be changed in Waldur, and the
account is never renamed.

The allocation name differs from the rule above in these cases:

- The offering's `account_name_generation_policy` plugin option is `project_slug`. The
  name is then built from the project slug, and from `<project slug>-0`, `-1`, … when
  that name is taken. With equal `project_prefix` and `allocation_prefix`, as in the
  example, the first candidate (`hpc_genomics`) is the project account itself, so the
  first allocation is `hpc_genomics-0`.
- `check_backend_id_uniqueness` is on and Waldur reports that the name was already used
  in this offering. The project-slug policy then tries the next suffix; the default
  policy fails the order.
- `check_backend_id_uniqueness` is on (under either policy) and the name passes that
  check but already exists in SLURM for another resource. The agent then retries with
  `<project slug>-0`, `-1`, … (here `hpc_genomics-0`). With the check off, the agent
  makes a single attempt and the order fails.

SLURM stores account names and descriptions in lower case, so `Example University`
is read back as `example university`.

## The account tree

In the default three-tier layout:

```text
root                                 root_account (default: default_account, then "root")
└── hpc_example-uni                  customer account
    └── hpc_genomics                 project account
        └── hpc_genome-assembly-2026 allocation account: the resource
            ├── alice                user associations
            └── bob
```

Each account carries a description and an organization:

| Account | Description | Organization | Parent |
|---------|-------------|--------------|--------|
| Customer | the organization's name | the account itself | `root_account` |
| Project | the project's name | the account itself | the customer account |
| Allocation | `<resource name> waldur-resource-<uuid hex>` | the project account | the project account |

The `waldur-resource-<uuid without dashes>` suffix is the [account ownership
marker](../README.md#account-ownership-marker): it ties the account to one Waldur
resource.

**Before:** no released version writes the marker yet (it is newer than 1.0.9-rc.2).
Accounts created by 1.0.8 and earlier carry the resource name alone, and are never
adopted by a retried order. Up to 1.0.8 a `|` in a name was written as is, which breaks
the agent's reading of that account; newlines are collapsed since 1.0.7 and double
quotes stripped since 0.9.9.

With `parent_account` set (flat layout) there is no customer tier: the project account
is created directly under `parent_account`, and `root_account` is not used.

**Before 1.0.5:** there was no `root_account`, and customer accounts were created under
`default_account`. Later versions do not move them: an existing customer account stays
under its old parent after `root_account` is set; only new customer accounts go under
`root_account`.

Several resources of one project share the customer and project accounts. Each
resource has its own allocation account.

```console
$ sacctmgr show assoc tree where cluster=demo format=Account%-40,User,Partition,Fairshare,QOS
Account                                        User  Partition     Share                  QOS
---------------------------------------- ---------- ---------- --------- --------------------
root                                                                   1               normal
 root                                         alice               parent               normal
 root                                           bob               parent               normal
 root                                          root                    1               normal
 hpc_example-uni                                                       1               normal
  hpc_genomics                                                         1               normal
   hpc_genome-assembly-2026                                            1               normal
    hpc_genome-assembly-2026                  alice               parent               normal
    hpc_genome-assembly-2026                    bob               parent               normal

$ sacctmgr show account hpc_genome-assembly-2026 format=Account%30,Descr%70,Org%15
                       Account                                                                  Descr             Org
------------------------------ ---------------------------------------------------------------------- ---------------
      hpc_genome-assembly-2026  genome assembly 2026 waldur-resource-0a1b2c3d4e5f40718293a4b5c6d7e8f9    hpc_genomics
```

Left-align the account column (`%-40`), or `tree` indents the names inside a
right-aligned column and the nesting cannot be seen.

## User associations

Every member of the Waldur project who has an offering username for this offering gets
one association with the allocation account. The username is the **offering user's
username** (Offering → Users in Waldur), not the person's Waldur login. A member
without one is skipped. The agent names them only at the `DEBUG` log level, so at the
default level a missing member shows no trace in the log. Service accounts and course
accounts of the project get associations on the allocation account too, so it can
hold users who are not project members.

How the association is created depends on the settings:

| Setting | `sacctmgr add user <name> account=<allocation> …` |
|---------|---------------------------------------------------|
| default | `DefaultAccount=<default_account> Share=parent` |
| `default_partition: p` | `DefaultAccount=… Partition=p`, without `Share=parent` (so a share of 1) |
| `enforce_offering_partitions: true` | `DefaultAccount=… Partitions=<offering's> Share=parent`, a row each |
| QoS enforcement, QoS chosen in the order | `DefaultAccount=… [Partitions=…] QosLevel=q DefaultQOS=q Share=parent` |

**Before:** associations created before 0.8.0 have no `Share=parent` (a share of 1);
later versions do not change them. `enforce_offering_partitions` exists since 1.0.4
(`default_partition` since 0.9.9), and QoS enforcement since 1.0.7.

`DefaultAccount=` follows `default_account_policy`:

- `common` (default): `default_account` for every user.
- `individual`: the allocation account itself.
- `none`: not set by the agent.

**Before 1.0.5:** there was no `default_account_policy`; every association got
`DefaultAccount=<default_account>`, as under `common`.

Under `common`, a user who has no association with `default_account` yet **gets one
from SLURM** when the agent adds them, because a default account needs an association.
This is the `root | alice` row in the tree above, and slurmdbd records it as a separate
association with `is_def=1`. Unless something stops it, that user can then submit jobs
to `default_account`. That is why the README recommends a restricted `default_account`
(see [Account settings](../README.md#account-settings-users-vs-accounts)). The agent
never removes this association. This was checked in CLI mode; in REST mode it depends on
how slurmrestd creates the association.

A member who leaves the Waldur project, or whose offering user is no longer active,
loses the association at the next membership sync. If it was their default account,
their `DefaultAccount` moves to one of their other accounts first. If it was their last
association, the user record is removed from slurmdbd. With `restrict_member_access` set on
the resource, every user association is removed.

**Before 1.0.8:** the agent removed the association with a plain `sacctmgr remove user
where name=<user> and account=<account>`. slurmdbd refuses that for a user's default
association while the user has others, so such a removal failed and the association
stayed.

```console
$ sacctmgr show user alice,bob withassoc format=User,DefaultAccount,Account%30,Partition
      User   Def Acct                        Account  Partition
---------- ---------- ------------------------------ ----------
     alice       root                           root
     alice       root       hpc_genome-assembly-2026
       bob       root                           root
       bob       root       hpc_genome-assembly-2026
```

## Limits

The resource's limits are written as `GrpTRESMins` on the **allocation account's
association**. Customer and project accounts get no limits. For each component with
`accounting_type` `limit`:

```text
GrpTRESMins[tres] = floor(Waldur limit × unit_factor)
cpu: 100 × 60000 = 6000000        mem: 50 × 61440 = 3072000 (MB-minutes)
```

The other kinds of component:

- **Prepaid (`accounting_type: one`)**: the monthly value is multiplied by the number of
  months from the resource's creation to its end date; without an end date it is not
  multiplied. The budget is recalculated and written at every membership sync, so a
  changed end date takes effect at the next one. Since 1.0.2.
- **Usage-based (`accounting_type: usage`) with a `limit` in the component config**:
  `limit × unit_factor`, the same for every resource.
- **Component mapping (`target_components`)**: the Waldur components are converted into
  the target TRES with their factors, and `unit_factor` is not used.
- **TRES unknown to SLURM**: dropped with a warning when limits are written at
  creation, on an end-date recalculation or on an association restore. A limit-change
  order does not filter them, so `sacctmgr` rejects it. Component keys must match
  `sacctmgr list tres` (for example `gres/gpu`, not `gpu`). **Before 1.0.4:** never
  dropped, so the create order failed.

With `qos_management.apply_limits_to_qos: true` the same `GrpTRESMins` goes on the
per-account QoS instead, and the account carries none.

**SLURM is the source of truth for limits.** At every membership sync the agent reads
the account's `GrpTRESMins` (the QoS's, with `apply_limits_to_qos`), divides each value
by `unit_factor` and, when the result differs from Waldur's limits, sends it to Waldur as
the resource's limits. A value changed by hand with `sacctmgr` therefore shows up in
Waldur. The sync does not fill in a limit missing in SLURM; it sends only what SLURM
holds, so such a component can drop out of Waldur's limits. Only a create or
limit-change order writes limits to SLURM. Only components in `backend_components` are
read back, so with component mapping (`target_components`) nothing is sent and Waldur
keeps the ordered limits.

**Before:** up to 1.0.8 the values were truncated to whole numbers both ways. An order of
2.75 k-Hours was written as 165000 CPU-minutes and read back into Waldur as 2. Since
1.0.9 SLURM gets whole TRES-minutes (floored, with a warning), and Waldur gets back
`held / unit_factor` with its fraction.

`sacctmgr` shows memory TRES converted to a unit (`mem=3000G`, which is 3072000 MB).
`sshare` and slurmdbd's transaction log show the raw number:

```console
$ sacctmgr -nP show assoc where cluster=demo account=hpc_genome-assembly-2026 \
    format=Account,User,ParentName,Fairshare,GrpTRESMins,MaxTRESMins,GrpSubmitJobs,QOS,DefaultQOS
hpc_genome-assembly-2026||hpc_genomics|1|cpu=6000000,mem=3000G|||normal|
hpc_genome-assembly-2026|alice||parent||||normal|
hpc_genome-assembly-2026|bob||parent||cpu=600000||normal|
```

The first row, with no user, is the account's own association: its parent, its limits
and its QoS. The user rows have no `ParentName`.

### Per-user limits

A per-user component limit set in Waldur becomes `MaxTRESMins` on that user's
association, converted with `unit_factor`. TRES without a user limit are written as
`-1` (cleared). In the output above, bob has a 10 k-Hours CPU limit. Since 0.6.1. SLURM applies
`MaxTRESMins` **per job**: slurmdbd stores it as `max_tres_mins_pj`. It does not cap
the user's total consumption on the account. Resources with `restrict_member_access`
get no per-user limits.

## QoS

The agent sets the account's QoS at every membership sync from the resource's state in
Waldur:

| Resource in Waldur | Account QoS |
|--------------------|-------------|
| neither paused nor downscaled | `qos_default` (default `normal`) |
| downscaled | `qos_downscaled` |
| paused | `qos_paused` |

Right after creation the account inherits its parent's QoS until the first membership
sync, unless `qos_management.enabled` attached a per-account QoS at creation (see
below). A swap that would leave the account's `DefaultQOS` outside the new list moves
`DefaultQOS` to the new QoS in the same command.

**Before 1.0.8:** the swap did not move `DefaultQOS`, so on accounts with one outside the
new list slurmdbd rejected it and the resource went to ERRED at every sync. **Before
1.0.4:** a restore was skipped when the account's QoS read back empty, which left some
accounts paused. Periodic settings could also carry a `qos_threshold`, and the agent
then downscaled the account itself when usage crossed it. Since 1.0.4 the QoS follows
only Waldur's `paused` and `downscaled` flags.

With `qos_management.skip_qos_swap: true` or QoS enforcement, the QoS is never swapped.
Pausing and downscaling set `GrpSubmitJobs=0` on the account, and restoring sets
`GrpSubmitJobs=-1`, which reads back as empty. With QoS enforcement the account-level
QoS is left as SLURM has it, and each user association carries the QoS chosen at order
time (`QosLevel`, `DefaultQOS`).

With `qos_management.enabled: true` a QoS named after the allocation account is created
with the configured `flags` (default `DenyOnLimit,NoDecay`), `GrpTRES`, `MaxJobs`,
`MaxSubmit`, `MaxWall` and `MinTRESPerJob`. It is added to the account's QoS list and
becomes its `DefaultQOS`, followed by any `additional_qos`. Without `skip_qos_swap`
it does not stay there: the next membership sync restores the account with
`set qos=<qos_default>`, which replaces the list and moves `DefaultQOS` along, so the
per-account QoS is detached and remains as an unused QoS. Only with `skip_qos_swap`
does the per-account QoS stay attached. `qos_management` exists since 0.9.9;
`skip_qos_swap`, `apply_limits_to_qos` and the `GrpSubmitJobs` lever since 1.0.7.

The QoS the agent last saw is stored in Waldur as the resource's `backend_metadata.qos`.

```console
$ sacctmgr -nP show assoc where cluster=demo account=hpc_genome-assembly-2026 user= \
    format=Account,Fairshare,GrpTRESMins,GrpSubmitJobs,QOS,DefaultQOS
hpc_genome-assembly-2026|1|cpu=6000000,mem=3000G||paused|     # paused
hpc_genome-assembly-2026|1|cpu=6000000,mem=3000G||normal|     # after restore
```

`user=` with no value keeps only the account's own row.

## Fairshare and raw usage

The agent creates accounts without a share, so customer, project and allocation
accounts have SLURM's default `Fairshare=1`. User associations get `Share=parent`
(except with `default_partition`, see above). Fairshare and raw usage change only
through [periodic settings](../README.md#periodic-settings) pushed by Waldur, which the
agent applies only with `periodic_limits.enabled`. For each message it writes, always on
the allocation account (also with `apply_limits_to_qos`):

- `fairshare=<n>`, when it differs from what SLURM holds;
- the message's `limit_type` (`GrpTRESMins`, `MaxTRESMins`, `GrpTRES`, …; default the
  configured `limit_type`) for the TRES named in the message whose values differ. A
  TRES the message leaves out keeps its value;
- `RawUsage=0` when the message asks for a reset.

**Before 1.0.7:** every message rewrote fairshare and limits whether they had changed or
not, so slurmdbd's transaction log shows a modify per message.

Example, after a message with `fairshare: 500`, `grp_tres_mins: {cpu: 7200000}` and a
reset:

```text
hpc_genome-assembly-2026|500|cpu=7200000,mem=3000G||normal|
```

A periodic `GrpTRESMins` is read back into Waldur like any other limit (here as
`cpu=120` k-Hours). Raw usage is checked with `sshare`; it is recalculated every
`PriorityCalcPeriod`, so it is not exactly 0 right after a reset:

```console
$ sshare -a -A hpc_genome-assembly-2026 -o Account%30,User,RawShares,RawUsage,GrpTRESMins%30
                       Account       User  RawShares    RawUsage                    GrpTRESMins
------------------------------ ---------- ---------- ----------- ------------------------------
      hpc_genome-assembly-2026                     1           0        cpu=6000000,mem=3072000
      hpc_genome-assembly-2026      alice     parent           0
      hpc_genome-assembly-2026        bob     parent           0
```

## Outside slurmdbd

These are created only when configured:

- **LDAP project group** (`ldap`): named after the allocation account, with the
  account's users as members.
- **Home directories** (`enable_user_homedir_account_creation`, on by default): one per
  user added, with `default_homedir_umask`, plus the quota in `homedir_quota`.
- **Project directory** (`project_directory`): named after the allocation account, with
  its Lustre quota.

See [LDAP project groups](../README.md#ldap-project-groups) and [Storage
quotas](../../../docs/slurm-storage-quotas.md).

## Over the resource's life

- **Limit change in Waldur**: `GrpTRESMins` is rewritten with the new values.
- **Project moved to another organization**: the project account is re-parented under
  the new customer account, which is created if missing. The allocation account moves
  with it. Not in the flat layout. **Before 1.0.4:** the project account stayed under the
  old customer.
- **Account or association lost**: see [Recovery](#recovery) below.
- **Termination**: the account is paused first (`GrpSubmitJobs=0` or `qos_paused`),
  then the users' jobs are cancelled, the user associations removed, and the account
  removed. A user whose default account it was gets one of their other accounts as
  default first. The per-account QoS and the LDAP group are deleted. The project account
  is removed with its last allocation, but the customer account is never removed. Users
  keep their other associations, including the one on `default_account`. **Before
  1.0.8:** no pause, so when slurmdbd refused the removal ("Job(s) active") the account
  stayed open to new jobs until a later attempt; and users whose default it was could
  not be removed.
- **Termination with `soft_delete: true`** (since 1.0.4): the same steps run, but
  instead of removing the account the agent sets every limit to 0
  (`GrpTRESMins=cpu=0,mem=0`), so it can be restored under the same backend ID. The
  account is also left paused, and its per-account QoS and LDAP group are deleted. With
  `apply_limits_to_qos` the zero limits are written to the QoS that was just deleted, so
  they fail.

### Recovery

What happens when SLURM loses an account or its association, for example a slurmdbd
restored from an old backup or a `sacctmgr remove` by hand. Three paths can repair it:

- **Membership sync**, every cycle. It processes only resources whose account record
  exists (`show account`); a resource without one drops out of the cycle quietly, and
  Waldur is not told.
- **Forced resync**: the service provider's *Synchronize offering resources* action in
  Waldur (`POST /api/marketplace-provider-offerings/<uuid>/sync_resources/`). It needs an
  agent in event mode (STOMP) that handles membership (`stomp_membership_sync_enabled`
  not `false`); otherwise Waldur answers 409. It recreates every missing account under its backend ID,
  with the customer and project accounts, limits, per-account QoS and marker, and then
  runs a membership sync in the same pass, which adds the users and sets the QoS.
- **A create or restore order** for a resource whose backend ID is set but whose account
  is missing: the account is created again under the same backend ID.

Both of the last two treat an account as missing only when its **record** is gone. Run
on SLURM 25.11 with the agent's code, the outcome depends on what was lost:

- **Record and association lost** (`sacctmgr remove account where name=X`, a wiped
  slurmdbd): the membership sync skips the resource; a forced resync restores
  everything.
- **Allocation association lost, record kept** (`… where name=X cluster=Y`, or any other
  removal scoped to a cluster): the membership sync fails to add users every cycle while
  the resource stays OK; a forced resync does nothing.
- **Project association lost as well** (`… where name=<project> cluster=Y` after the
  above): the membership sync restores both associations, the limits, the users and the
  QoS in one cycle; a forced resync does nothing.

The second case is the one to watch for. The record makes the account look present to
every path, but there is nothing on the cluster to attach users or limits to:

- The agent logs `User sync for resource … is incomplete` at ERROR every cycle.
- The QoS restore reports success, because `sacctmgr` answers "Nothing modified".
- The resource stays OK in Waldur, with a fresh last-sync time.

To repair it by hand, remove the record (`sacctmgr -i remove account where name=X`,
without `cluster=`, when no other cluster uses the account) and run a forced resync. Or
add the association back under the project account
(`sacctmgr -i add account X parent=<project account> cluster=Y`). The next membership
sync then adds the users, but writes no limits: the account runs **without
`GrpTRESMins`** until a limit-change order, so set them by hand too.

The association restore in the membership sync works only in the three-tier layout
(not with `parent_account`), and is skipped when `cluster_name` is unset and slurmdbd
serves several clusters. **Before 1.0.9:** the membership sync never restored an
association; the forced resync exists since 1.0.5.

**Termination with `cluster_name` set leaves account records behind** (CLI mode, since
1.0.0, when the agent began adding `cluster=`). The agent runs
`sacctmgr remove account where name=<account> cluster=<name>`. That removes the
account's association on the cluster, but slurmdbd keeps the account record, as it does
for any removal scoped to a cluster. After termination:

```console
$ sacctmgr -nP show account hpc_genome-assembly-2026
hpc_genome-assembly-2026|genome assembly 2026 waldur-resource-0a1b2c3d4e5f40718293a4b5c6d7e8f9|hpc_genomics
$ sacctmgr -nP show assoc where account=hpc_genome-assembly-2026
$
```

`sacctmgr list account` is not narrowed by `cluster=`, so the agent still finds the
leftover record, which keeps `hpc_genomics` as its organization. The project account is
therefore kept too, and the tree shows `hpc_example-uni` and `hpc_genomics` with no
allocation under them. Without `cluster_name`, in REST mode (which deletes the account
outright) and in versions before 1.0.0, the records are removed.

The leftover record also keeps the name taken. A new order whose resource gives the
same account name (the same resource name in the same offering, for example) finds the
account, sees another resource's marker in its description, and fails, unless the
`project_slug` policy or `check_backend_id_uniqueness` makes it move on to
`<project slug>-0` (see [Account names](#account-names)).

## Debugging commands

All commands are read-only. Replace `ACCOUNT` with the resource's backend ID and `USER`
with an offering username. When the offering sets `cluster_name`, add `cluster=<name>`
to the `assoc` and `user` queries and `--cluster=<name>` to `sshare` and `sacct`, but
not to `show account` (see [the worked example](#the-worked-example)). `sacctmgr -nP`
gives parsable output, the same form the agent reads. Every command was run against
SLURM 25.11.

```bash
# Is there an account, and is it this resource's? (description ends with the marker)
sacctmgr show account ACCOUNT format=Account%30,Descr%70,Org%20

# Its place in the tree, its users, shares and QoS
sacctmgr show assoc tree where account=ACCOUNT format=Account%-40,User,Partition,Fairshare,QOS,DefaultQOS

# Everything the agent writes on the account and its users
sacctmgr show assoc where account=ACCOUNT \
  format=Account%30,User,ParentName%20,Partition,Fairshare,GrpTRESMins%40,MaxTRESMins%40,GrpSubmitJobs,QOS,DefaultQOS

# The account's own row only
sacctmgr -nP show assoc where account=ACCOUNT user= format=Account,GrpTRESMins,GrpSubmitJobs,QOS,DefaultQOS

# A user's accounts and default account
sacctmgr show user USER withassoc format=User,DefaultAccount,Account%30,Partition

# Accounts the agent created under a prefix, with their markers
sacctmgr -nP show account format=Account,Descr,Org | grep '^hpc_'

# TRES names the component keys must match
sacctmgr list tres format=Type,Name,ID

# Per-account QoS (qos_management): flags and limits
sacctmgr show qos ACCOUNT format=Name,Flags,GrpTRES,GrpTRESMins,MaxJobs,MaxSubmit,MaxWall,MinTRESPerJob

# Usage and raw (fair-share) usage in raw units
sshare -a -A ACCOUNT -o Account%30,User,RawShares,NormShares,RawUsage,GrpTRESMins%40,GrpTRESRaw%60

# What changed, when, and who did it: slurmdbd's audit log
sacctmgr show transactions start=2026-01-01 format=TimeStamp,Actor,Action%20,Where%40,Info%80

# Can the user submit to the account? (run as that user; nothing is queued)
sbatch --test-only -A ACCOUNT --wrap=true

# Scheduler settings that interact with limits and raw usage
scontrol show config | grep -iE 'AccountingStorage(Enforce|TRES)|Priority(Type|DecayHalfLife|UsageResetPeriod|CalcPeriod)'
```

`sbatch --test-only` answers `Job … to start at …` for a user with an association, and
`allocation failure: Invalid account or account/partition combination specified` for
one without. Limits are enforced only when `AccountingStorageEnforce` includes `limits`
(and `qos` for QoS limits). Without that, `GrpTRESMins` is stored but never stops a job.

The usage the agent reports is computed with `sacct` over the month (see [Usage
reporting](../README.md#usage-reporting)). To compare by hand:

```bash
sacct --noconvert --truncate --allocations --allusers -A ACCOUNT \
  --starttime=2026-12-01T00:00:00 --endtime=now --format=JobID,User,Account,Elapsed,ReqTRES%60,AllocTRES%60
```

### Mismatches and their usual cause

| What you see | Usual cause |
|--------------|-------------|
| No account with the backend ID | Failed order, termination, or a lost account (forced resync) |
| Account exists, no association on the cluster | A removal scoped to the cluster; see [Recovery](#recovery) |
| Description without `waldur-resource-…` | Created by 1.0.8 or earlier, or by hand |
| A project member has no association | No offering username (logged at DEBUG only), or membership sync not running |
| Every user also has a `root` association | `default_account_policy: common` with `default_account: root` |
| A user association with share 1, not `parent` | `default_partition` is set, or it was created before 0.8.0 |
| Customer account under `default_account`, not `root_account` | Created before 1.0.5 |
| Per-account QoS exists but is not on the account | `qos_management` without `skip_qos_swap` (see [QoS](#qos)) |
| `GrpTRESMins` ≠ Waldur limit × `unit_factor` | A periodic policy or a manual change; the sync copies it to Waldur |
| Waldur limit lost its fraction (2.75 → 2) | Read back by 1.0.8 or earlier |
| A component missing from `GrpTRESMins` | Its key is not a TRES (`sacctmgr list tres`), or it is not `limit`/`one` |
| Account still `paused` after a restore in Waldur | Membership sync not running, or no `qos_default` QoS in SLURM |
| Jobs run past `GrpTRESMins` | `AccountingStorageEnforce` lacks `limits` |
| Account and project records left after termination | `cluster_name` is set (see above) |
| New order fails: the account name already exists | A record left by a termination, or an account made by hand |

## Earlier versions

What each release changed in the objects described above, newest first. The page
describes `main`. Objects stay as the version that created them left them unless a
later sync rewrites them (QoS, limits, project parent); account descriptions, the
customer parent and association shares are never rewritten.

- **After 1.0.9-rc.2 (unreleased):** allocation descriptions end with the
  `waldur-resource-<uuid>` marker; a `|` in a name is written as `/`.
- **1.0.9-rc.1:** a lost association is restored by `sync_resource_project`; limits are
  floored to whole TRES-minutes and keep their fraction in Waldur (before: truncated to
  whole numbers both ways).
- **1.0.8:** termination pauses the account first; default accounts are moved before
  associations are removed, and a user's last association takes the user record with
  it; QoS swaps move `DefaultQOS`; `usage_tres_source`.
- **1.0.7:** QoS enforcement (`QosLevel`/`DefaultQOS` on associations), the
  `GrpSubmitJobs` lever, `skip_qos_swap` and `apply_limits_to_qos`; periodic settings
  skip unchanged values; REST mode; newlines in descriptions collapsed.
- **1.0.5:** `root_account` (customer accounts no longer created under
  `default_account`); `default_account_policy`; the forced resync recreates missing
  accounts.
- **1.0.4:** `enforce_offering_partitions`; project accounts re-parented when a project
  moves; `soft_delete`; unknown TRES dropped; the QoS follows only Waldur's flags
  (agent-side usage thresholds removed); a restore is no longer skipped on an empty QoS
  read.
- **1.0.2:** prepaid components (budget × months).
- **1.0.0:** `cluster=` added to `sacctmgr`, `sacct` and `scancel` when `cluster_name`
  is set.
- **0.9.9:** `qos_management`; `default_partition`; double quotes stripped from
  descriptions.
- **0.8.0:** `Share=parent` on user associations; periodic settings;
  `check_backend_id_uniqueness`.
- **0.6.1:** per-user `MaxTRESMins`.

The general upgrade steps are in [Upgrading the SLURM plugin](upgrading.md).

For a field-by-field comparison with Waldur, including the expected values from the
periodic policy and the `sacctmgr` commands that would fix them, run
[`waldur_site_diagnose_slurm_account`](../README.md#account-diagnostics) with the
backend ID.
