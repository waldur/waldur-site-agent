# waldur-site-agent-rancher-kc-crd

CRD-driven Rancher plugin for Waldur Site Agent. Translates each Waldur `ResourceProject` into a
`ManagedRancherProject` Custom Resource: the Rancher project, its quotas, and one role binding per
mapped Waldur role. The `rancher-keycloak-operator` running inside the target Kubernetes cluster
reconciles them in Rancher.

Access comes only from Waldur. Nobody's membership is written to the CR or to Keycloak: a Keycloak
protocol mapper asks Waldur at login which roles the user holds and writes the matching group
names into the token, and Rancher grants access through the bindings for those groups.

## At a glance

| Entry point | Group | Role |
|---|---|---|
| `rancher-kc-crd` | `waldur_site_agent.backends` | membership sync only |
| `waldur-rancher-kc-crd-import` | console script | one-off migration of existing Rancher access into Waldur |

**Modes:** `membership_sync`, `event_process`.

| Operation | Behaviour |
|---|---|
| Create / terminate resource | Not handled — clusters pre-exist; use another backend for orders |
| ResourceProjects | One `ManagedRancherProject` CR each, a binding per mapped role; removed ones are deleted |
| Add / remove members | **No-op** — a grant or revoke reaches Rancher with the user's next token |
| Pause / downscale / restore | **No-op** — returns `True` without changing anything |
| Usage reporting | **No-op** — reports nothing |

## Expected operator

This plugin only writes CRs — it relies on [`waldur/rancher-keycloak-operator`][operator-github]
running in the target Kubernetes cluster with `MEMBERSHIP_MODE=token`, in which the operator
creates no Keycloak groups and only binds the group names in Rancher. The operator owns the
`ManagedRancherProject` CRD and is the only thing that talks to the Rancher API.

The CRs carry `spec.keycloak.roleBindings[]` and `spec.cluster.keycloak.roleBindings[]` as
`{groupName, rancherRole}`, without the `members`, `parentGroupName` and `enabled` fields of the
old Keycloak mode, so the plugin needs an operator whose CRD has dropped them.

[operator-github]: https://github.com/waldur/rancher-keycloak-operator

## Scope

**`membership_sync_backend` only.** It does not provision or terminate Rancher clusters, does not
process orders, and does not report usage.

**Cluster pre-exists.** Each Waldur Resource's `backend_id` is its Rancher cluster ID.

**Opt-in per offering.** Set `membership_sync_backend: rancher-kc-crd` on the offering's
site-agent config to route it through this plugin. The site agent's generic team-vs-backend
membership diff is skipped (`skip_resource_team_diff`): the plugin reports no members.

---

## How access works

On every membership-sync cycle the agent lists the ResourceProjects of each Resource and writes,
per ResourceProject:

- one `ManagedRancherProject` CR with the Rancher project name, quotas (`limits`), description,
  organization and project slugs, and `resourceProjectUuid`, which ties the CR to its Rancher
  project (see below);
- one binding per `role_map` entry (project scope) and per `cluster_role_map` entry (cluster
  scope), whoever holds the role in Waldur;
- group names rendered from `group_name_template` and `cluster_group_name_template`.

It never calls the `list_users` endpoints and reports no per-user state. The ResourceProject's
state in Waldur follows the CR's phase (`Ready` → OK, `Error` → Erred with the failing
conditions).

**The Keycloak mapper must render the same group names.** The defaults are:

| Scope | Default template | Example |
|---|---|---|
| project | `c_${cluster_id}_${rp_uuid}_${role_name}` | `c_c-m-abc12345_8706dd1a…_project_admin` |
| cluster | `c_${cluster_id}_${resource_uuid}_cluster_${role_name}` | `c_c-m-abc12345_3f2a…_cluster_cluster_admin` |

`rp_uuid` and `resource_uuid` are 32 hex characters and `role_name` is the Waldur role name. The
cluster template carries `${resource_uuid}` so two Waldur resources that point at the same
cluster (same `backend_id`) do not share cluster groups. A custom template on one side needs the
same template on the other, or the binding names a group nobody's token carries.

A role added to a map shows up as a new binding on the next cycle; a role removed from a map drops
its binding.

### Rancher roles

Waldur must be the only place that grants access to these projects, so no role in `role_map` may
let its holder grant access inside Rancher. The built-in `project-owner` breaks that rule:
validated on Rancher v2.14.3, a `project-owner` can add any Rancher user to the project, create
RoleBindings in the project's namespaces (it inherits Kubernetes `admin`) and edit the project,
including the quotas Waldur sets. None of these changes come from Waldur, and none of them are
removed. `cluster-owner` does the same at cluster scope.

The Rancher setup therefore has to provide this mapping:

| Waldur role | Rancher role template |
|---|---|
| `project_admin` (resource project) | [`waldur-project-admin`][wpa-template] |
| `project_member` (resource project) | `project-member` (built-in) |
| `cluster_admin` (resource) | [`waldur-cluster-admin`][wca-template] |

`waldur-project-admin` is `project-owner` without those rights: project members are read-only, it
inherits Kubernetes `edit` instead of `admin`, and it has no `own` on the project. It can still
create namespaces in the project, run workloads in them and read nodes. `waldur-cluster-admin` is
the cluster-scope counterpart. Both templates ship in the operator repository; apply them to the
Rancher management cluster (`kubectl apply -f …`) before pointing the maps at them: the operator
refuses to bind a role template that doesn't exist (`UnknownRoleTemplate`).

[wpa-template]: https://github.com/waldur/rancher-keycloak-operator/blob/main/examples/waldur-project-admin.roletemplate.yaml
[wca-template]: https://github.com/waldur/rancher-keycloak-operator/blob/main/examples/waldur-cluster-admin.roletemplate.yaml

---

## Architecture

```mermaid
flowchart LR
    subgraph Waldur ["Waldur Mastermind"]
        WR[Resource]
        WRP[ResourceProject]
        WR --- WRP
    end

    subgraph Agent ["Site Agent / this plugin"]
        PR[pull_resource]
        TR[translator.build_cr_spec]
        CC[CrdClient.apply / list / delete]
    end

    subgraph K8s ["Kubernetes cluster"]
        CR[(ManagedRancherProject CR)]
        OP[rancher-keycloak-operator]
        CR -. watched by .-> OP
    end

    subgraph IdP ["Login"]
        KC[Keycloak + Waldur mapper]
    end

    RA[Rancher Mgmt API]

    Waldur -- "SDK GET<br/>provider-resource-projects" --> PR
    PR --> TR --> CC -- "kube apply" --> CR
    CR -- "status.phase" --> PR
    PR -- "set_state_ok / erred" --> Waldur

    OP -- "v3 REST: projects, quotas, PRTB/CRTB" --> RA
    Waldur -- "roles at login" --> KC
    KC -- "token with group names" --> RA
```

## Sequence: one membership-sync cycle

```mermaid
sequenceDiagram
    autonumber
    participant SA as Site Agent
    participant PG as plugin
    participant W as Waldur API
    participant K as Kubernetes API
    participant OP as Operator
    participant R as Rancher

    SA->>PG: pull_resource(WaldurResource)
    PG->>W: GET /api/marketplace-provider-resource-projects/?resource_uuid=…
    W-->>PG: [RP1, RP2, …]
    loop per ResourceProject
        PG->>PG: build_cr_spec(resource, RP, role maps)
        PG->>K: kube apply ManagedRancherProject (server-side)
        K-->>OP: watch event (create/update)
        OP->>R: ensure project (create, or adopt by annotation), quota
        OP->>R: ensure PRTB / CRTB per binding (group principal)
        OP->>K: patch status
        PG->>K: kube get ManagedRancherProject
        PG->>W: set_state_ok / set_state_erred from status.phase
    end
    PG->>K: list ManagedRancherProject by label waldur.io/resource-uuid
    PG->>K: kube delete (CRs whose RP no longer in Waldur)
    PG-->>SA: BackendResourceInfo(users=[])
```

**Key invariants:**

- **Idempotent.** Re-applying the same CR yields the same Rancher project and bindings.
- **One CR per ResourceProject**, named `<resource.slug>-<rp.uuid[:8]>`. Stable across renames.
- **Orphan pruning by label.** CRs carry `metadata.labels.waldur.io/resource-uuid`; on each sync
  the plugin deletes any label-matching CR whose ResourceProject is gone from Waldur.

**Adoption and deletion go by annotation, not by name.** The operator marks each Rancher project
it creates with the annotation `waldur/resource_project_uuid`. It adopts an existing project only
when that annotation equals the CR's `spec.resourceProjectUuid`; a project with the same name but
no annotation, or another UUID, is left alone and a new project is created next to it. When a CR
is deleted, the operator deletes only the project it tracks (`status.rancherProjectId`), and only
while that project still carries the CR's annotation; otherwise it leaves Rancher untouched. To
bring an existing project under a ResourceProject, annotate it first — the import below does that.

---

## Sequence: orphan-CR pruning

```mermaid
sequenceDiagram
    autonumber
    participant SA as Site Agent
    participant W as Waldur
    participant K as Kubernetes
    participant OP as Operator
    participant R as Rancher

    Note over SA: pull_resource loop completes — 2 CRs applied for RP1, RP2
    SA->>W: GET resource-projects?resource_uuid=…
    W-->>SA: [RP1] (RP2 was deleted in Waldur)
    SA->>K: list mrp -l waldur.io/resource-uuid=…
    K-->>SA: [CR_RP1, CR_RP2]
    Note over SA: expected={CR_RP1}<br>found={CR_RP1, CR_RP2}<br>orphans={CR_RP2}
    SA->>K: kube delete CR_RP2
    K-->>OP: watch event (delete + finalizer hold)
    OP->>R: delete PRTBs for RP2's project
    OP->>R: GET /v3/projects/<tracked id>
    alt still annotated waldur/resource_project_uuid=<RP2 uuid>
        OP->>R: DELETE /v3/projects/<tracked id>
    else missing, or annotation removed or changed
        Note over OP: leave Rancher untouched
    end
    OP->>K: remove finalizer (CR fully gone)
```

**Why pruning lives in the plugin, not the operator:** the operator
doesn't know about Waldur — the Waldur RP list is the source of
truth, and only the plugin sees both sides. The label selector keeps
pruning safe: CRs without the label (manually-created, or from a
different source) are never touched.

---

## Migrating existing access into Waldur

`waldur-rancher-kc-crd-import` is a **one-off migration tool**, not part of the agent. Waldur is
the only source of access: the agent never reads the bindings a cluster already has, and the
Keycloak token carries only the roles Waldur knows. Pointed at a cluster that is already in use,
the operator adopts only the Rancher projects annotated with their ResourceProject's UUID (and
creates a second project next to any other), and access granted only in Rancher or Keycloak is
not in anyone's token. Import it into Waldur **before the agent's
first sync**. Moving from the operator's old Keycloak mode is covered by the operator's
[migration runbook][runbook].

This assumes the offering's Resources already exist in Waldur with `backend_id` set to the
Rancher cluster ID. The command reads the agent config for the offering, `role_map` and
`cluster_role_map`, and takes the Rancher and Keycloak credentials from the environment variables
the operator uses:

```bash
export RANCHER_URL=https://rancher.example.com RANCHER_BEARER_TOKEN=token-...
export KEYCLOAK_URL=https://keycloak.example.com KEYCLOAK_REALM=rancher \
       KEYCLOAK_USERNAME=... KEYCLOAK_PASSWORD=...   # also KEYCLOAK_USER_REALM, *_VERIFY_SSL
export WALDUR_API_TOKEN=...   # a staff token; see below

# 1. Read every cluster of the offering: projects, PRTBs, CRTBs, and the Keycloak
#    users behind them (group principals expand to the group's direct members).
uv run waldur-rancher-kc-crd-import inventory -c waldur-site-agent-config.yaml \
    -o inventory.json

# 2. Review the plan (dry run), then apply it.
uv run waldur-rancher-kc-crd-import apply -c waldur-site-agent-config.yaml -i inventory.json
uv run waldur-rancher-kc-crd-import apply -c waldur-site-agent-config.yaml -i inventory.json \
    --execute --report import-report.json
```

To try the import on part of the offering first, narrow both commands with the same filters
(each can be repeated):

| Filter | Matches |
|--------|---------|
| `--cluster c-m-abc12345` | Rancher cluster ID (`Resource.backend_id`) |
| `--resource <uuid-or-name>` | Waldur Resource |
| `--project <name-or-id>` | Rancher project, by name, `c-m-…:p-…` ID or bare `p-…` ID |

`--project` imports project-scope bindings only. Cluster role bindings don't belong to any one
project, so they are left out.

```bash
uv run waldur-rancher-kc-crd-import inventory -c waldur-site-agent-config.yaml \
    --cluster c-m-abc12345 -o inventory-c-m-abc12345.json
uv run waldur-rancher-kc-crd-import apply -c waldur-site-agent-config.yaml \
    -i inventory-c-m-abc12345.json --project analytics
```

`apply` creates a ResourceProject for each Rancher project, named like the project, and records
the Rancher project ID as its `backend_id`. It then annotates the Rancher project with
`waldur/resource_project_uuid=<ResourceProject UUID>`, so that the operator adopts it instead of
creating a second one, and grants each user the Waldur role that maps back to their Rancher role
template: `role_map` for project bindings, `cluster_role_map` for cluster bindings. The dry run
lists the annotation as `mark`. It can be re-run safely: existing ResourceProjects, roles and a
matching annotation are left as they are, and a missing `backend_id` or annotation is filled in.

The annotation is the only thing the import writes to Rancher, read back from the live project
and merged with its other annotations. The Rancher token must be allowed to update the projects:
an admin token, or one of a user who is `cluster-owner` of each cluster, as the operator's token
is.

The Waldur token must be a **staff token**. The import lists the offering's resources as their
provider, records backend IDs through the provider API, and looks users up across organizations;
neither the agent's own token nor an organization owner's token can do all three.

**Quotas.** The operator replaces a project's Rancher quota with the ResourceProject's `limits`
on every sync, so a ResourceProject without limits clears the quota. `apply` therefore copies
each project's `resourceQuota.limit` into the new ResourceProject: `limitsCpu` becomes `cpu`
(millicores), `limitsMemory` becomes `memory`, and `requestsStorage` becomes `storage`. Other quota
keys (pods, `requests.cpu`, and so on) have no Waldur equivalent. The plan flags them with
`WARN`, because the first sync removes them. It also flags an existing ResourceProject that has
no limits while its Rancher project has a quota. The offering must accept these limits, or the
creation fails and is reported.

The plan lists everything it skips, with the reason:

- the `Default` and `System` projects (`--include-system` imports them);
- a Rancher project already linked, by `backend_id`, to a ResourceProject with a different
  name: a second ResourceProject would put two CRs on one project;
- a Rancher project whose `waldur/resource_project_uuid` annotation already names another
  ResourceProject, grants included: it belongs to that one;
- several projects on one cluster sharing a name, because a ResourceProject of that name could
  stand for any of them;
- role templates that no Waldur role maps to, and Waldur roles the offering doesn't define;
- principals that aren't Keycloak OIDC users or groups (local Rancher users, other auth
  providers);
- Keycloak users with no matching active Waldur user under the identity settings (below), for
  example a user who has never logged in to Waldur.

Rancher makes whoever creates a project its `project-owner`. Projects created by one admin
therefore all carry that admin's binding, and the import grants the matching Waldur role on every
one of them if the admin has a Waldur account. Drop those entries from the inventory if that
isn't wanted.

The inventory is a plain JSON file, so you can drop entries from it before running `apply`. It
is written with mode `0600`, because it names users and, in civil-code mode, contains civil
codes.

After the agent's first sync, confirm the CRs are `Ready` and that users have access through the
groups in their token. Then delete the old bindings in Rancher; the operator never removes them. Keep in
mind that an adopted project is treated like any other: **removing its ResourceProject from
Waldur deletes the Rancher project**.

**Identity settings.** To find the Waldur user behind a Keycloak user, the import matches the
Keycloak username by default against the Waldur username. Other deployments set it on the command
line (both `inventory` and `apply`, with the same values); the `keycloak_*` settings of an older
agent config are read too, and the flags override them:

| Flag | Old setting | Values |
|---|---|---|
| `--identity-source` | `keycloak_user_identity_source` | `username` (default), `uuid`, `civil_number` |
| `--user-lookup` | `keycloak_user_lookup` | `username` (default), `id` (with `uuid`), `attribute` |
| `--lookup-attribute` | `keycloak_lookup_attribute` | Keycloak user attribute, with `--user-lookup attribute` |
| `--identity-template` | `keycloak_user_identity_template` | e.g. `EE${value}` (default `${value}`) |
| `--[no-]identity-lowercase` | `keycloak_user_identity_lowercase` | default: lowercase for `username` lookup only |

The agent refuses to start with those settings in its config, so remove them once the import is
done.

[runbook]: https://code.opennodecloud.com/waldur/rancher-keycloak-operator/-/blob/main/docs/migrate-from-keycloak-mode.md

---

## Configuration reference

| Key | Type | Required | Description |
|---|---|---|---|
| `waldur_api_url` | string | no | Mastermind API root with `/api/`; see **note B**. |
| `waldur_api_token` | string | no | Long-lived token from `/api/users/<uuid>/keys/`. Don't use a session token. |
| `waldur_verify_ssl` | bool | no (default `true`) | TLS verify for Waldur calls. |
| `kubeconfig_path` | string | no | Path to a kubeconfig file. Omit to use in-cluster credentials. |
| `context` | string | no | kubeconfig context to use when `kubeconfig_path` is set. |
| `namespace` | string | no (default `waldur-system`) | Namespace for `ManagedRancherProject` CRs. |
| `role_map` | dict | no (default `{}`) | Resource-project role → Rancher project role template ID. |
| `cluster_role_map` | dict | no | Resource role → Rancher cluster role template ID; none when unset. |
| `group_name_template` | string | no | Project group name, vars in **note A**. |
| `cluster_group_name_template` | string | no | Cluster group name, vars in **note A**. |
| `membership_source` | string | no | **Deprecated**: only `token` is accepted, and it changes nothing. |

Defaults: `group_name_template` is `c_${cluster_id}_${rp_uuid}_${role_name}`,
`cluster_group_name_template` is `c_${cluster_id}_${resource_uuid}_cluster_${role_name}`.

**Note B — Waldur API credentials.** Optional to the loader, but without them `pull_resource`
does nothing. The plugin strips a trailing `/api` for the SDK.

The settings are validated by
`waldur_site_agent_rancher_kc_crd.schemas.RancherKcCrdBackendSettingsSchema`; a misspelt key is
logged as a warning when the agent loads its configuration. The settings of the removed sync
mode (`membership_source: sync`, `keycloak_user_*`, `keycloak_use_user_id`,
`keycloak_identity_provider`, `parent_group_name`, `import_external_members`,
`identity_bridge_source`, `external_member_username_prefix`) stop the backend from starting, with
a pointer to the operator's [migration runbook][runbook]: ignoring them would silently drop every
member's access.

`spec.clusterId` is resolved from each Resource's `backend_id` (1:1 with a Rancher cluster). An
empty `backend_id` raises a clear `KeyError` rather than emitting an invalid CR.

**Note A — template variables.**

| Variable | Source | Notes |
|---|---|---|
| `${cluster_id}` | `Resource.backend_id` | Rancher cluster ID, opaque |
| `${role_name}` | role map key | Waldur role name (before mapping) |
| `${resource_uuid}` | `Resource.uuid` | Full 32-char hex |
| `${rp_uuid}` | `ResourceProject.uuid` | Full 32-char hex; project scope only |
| `${rp_uuid_short}` | first 8 chars of `${rp_uuid}` | Same as `cr_name`; project scope only |
| `${customer_slug}` | `Resource.customer_slug` | Waldur Customer (organization) slug |
| `${project_slug}` | `Resource.project_slug` | Waldur Project slug (parent Project; RPs have no slug) |
| `${resource_slug}` | `Resource.slug` | Waldur Resource slug |
| `${project_name}` | `ResourceProject.name` | Human-readable; may contain spaces; project scope only |

**Custom-template constraints.**

1. The Keycloak mapper must render the same template.
2. A project template MUST include a per-project discriminator (`${rp_uuid}`, `${rp_uuid_short}`
   or `${project_name}`); without it, projects share one group and a role on project A also grants
   B, C, … through the shared group's bindings.
3. Slugs and `project_name` are **mutable**: renaming the entity in Waldur renames the group, and
   the binding follows on the next cycle.
4. Keycloak's `GROUP.NAME` column is `varchar(255)`. The plugin raises a `ValueError` at render time
   if a name would exceed it; prefer `${rp_uuid_short}` in long templates.

---

## Troubleshooting

**Plugin logs `HTTP/1.1 401 Unauthorized` from Waldur on every iteration**
: `waldur_api_token` is a session token from `/api-auth/password/` (rotates on each call). Use a long-lived
  API token from `/api/users/<uuid>/keys/`.

**`pull_resource` succeeds but no CRs are created**
: The resource has an empty `backend_id`. The agent's resource fetcher
  (`waldur_site_agent/common/processors.py:_get_waldur_resources`) drops resources without one. Fix:
  `POST /api/marketplace-provider-resources/<uuid>/set_backend_id/`.

**Plugin logs `IndexError: list index out of range` in processor `__init__`**
: Customer is not registered as a service provider. Fix: `POST /api/marketplace-service-providers/`
  with the `customer` URL.

**Plugin logs `GET .../api/api/marketplace-provider-resource-projects/...` (doubled `/api/`)**
: You're on a build older than the URL fix bundled with the orphan-pruning commit. Pull latest plugin code,
  or as a workaround drop the trailing `/api/` from `waldur_api_url`.

**The agent refuses to start: `membership_source: 'sync' is no longer supported`**
: The config was written for the removed sync mode, or still carries one of its settings
  (`keycloak_user_*`, `keycloak_use_user_id`, `keycloak_identity_provider`, `parent_group_name`,
  `import_external_members`, ...). Follow the operator's [migration runbook][runbook], then remove
  them.

**A user holds a role in Waldur but has no access in Rancher**
: Check the groups in their token (Keycloak admin → Clients → Client scopes → Evaluate). Rancher
  reads the token at login, so a grant shows up at the next login. A group name that differs
  from the binding's `groupName` means the mapper and the agent render different templates.

**The operator creates a second Rancher project next to an existing one**
: The existing project has no `waldur/resource_project_uuid` annotation, or another UUID. The
  operator never adopts by name. Run the import's `apply`, or annotate the project with the
  ResourceProject's UUID, then delete the duplicate.

**A ResourceProject was removed but its Rancher project remains**
: The tracked project no longer carries the CR's annotation (it was removed or changed), so the
  operator left it alone. Delete it by hand if that is intended.

Operator `status.conditions` to check for any CR (`kubectl describe mrp <name>`):

| Condition | What `status=False` means |
|---|---|
| `RancherProjectReady` | Rancher create/adopt failed. Check operator log for `httpx.HTTPStatusError`. |
| `ResourceQuotaReady` | `spec.resourceQuotas` apply failed. |
| `RancherBindingsReady` | PRTB/CRTB creation failed — usually an unknown `rancherRole` in a role map. |

---

## Development

```bash
# Workspace install
cd <repo-root>
uv sync --all-packages

# Run unit tests for this plugin only
cd plugins/rancher-kc-crd && uv run pytest tests/

# Integration tests (requires a real K8s cluster with operator + CRDs)
K8S_CRD_TEST=1 \
RANCHER_CLUSTER_ID=c-m-abc12345 \
KUBE_CONTEXT=docker-desktop \
  uv run pytest tests/test_backend_integration.py -v

# Lint + format
uvx prek run --all-files
```

`tests/` holds pure unit tests (translator, backend, status reader, settings schema, import tool)
and `test_backend_integration.py`, which only runs with `K8S_CRD_TEST=1` against a real cluster
with the operator and CRDs installed.

---

## Companion components

| Component | Role |
|---|---|
| [`rancher-keycloak-operator`][operator-github] (separate repo) | Reconciles `ManagedRancherProject` CRs. |
| `ManagedRancherProject` CRD (in operator helm chart) | API surface the plugin writes to. |
