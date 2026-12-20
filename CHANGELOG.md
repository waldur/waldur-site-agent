# Changelog

## 1.0.9-rc.2 - 2026-12-20

- **SLURM**: Collect the cluster's software catalogue and publish it to Waldur. (#69)
- **SLURM**: Give each concurrent order for the same project its own SLURM account. (#139)
- **SLURM**: Restore a missing SLURM account association in `sync_resource_project`. (#142)
- **Ceph S3**: Meter usage with `unit_factor_reporting`, so storage can be billed in TB-days. (#149)
- **Core**: Round reported usage up when a component's `usage_rounding` asks for it. Keep twelve decimals in the accrual checkpoint so small increments add up. (#150, #151)
- **Core**: Fit limits to the precision each component declares, and log any value that gets floored. (#20)
- **Core**: Send `unit_factor` to Waldur from `waldur_site_load_components`, and log component writes that Waldur refuses. (#144)
- **Core**: Publish the core component fields and the ceph-s3 component schema in the plugin catalogue. (#153)
- **Core**: Create resources on a release the backend does not support, and log a warning. (waldur/waldur-mastermind#1702)
- **Core**: Report the loaded configuration version to Waldur, and warn when a restart is needed. (waldur/waldur-mastermind#1641)
- **Core**: Report each dependency only once. (waldur/waldur-mastermind#1744)
- **Core**: Trim surrounding whitespace from backend settings.
- **Core**: Add Semgrep guardrails that require a timeout on every subprocess, TLS verification on by default and safely quoted `sacctmgr` values. (#154)
- **LiteLLM**: Keep the plugin away from keys it did not create for the resource. (#96)
- **LiteLLM**: Harden the key-handling code paths and improve error reporting. (#100)
- **Docs**: Add a reliability summary covering what recovers by itself, what needs a person and what to watch. Describe quorum subscription queues in the broker failures guide. (waldur/waldur-mastermind#1611)
- **Docs**: Explain how to run the agent image as any UID at container start, and run the Ceph S3 guide's agent pair with Docker Compose.

> 22 commits, 131 files changed (+10317/-668 lines)

---

## 1.0.8 - 2026-12-09

### Highlights

This release adds a generic GitLab pipeline plugin. Operators can now provision Waldur resources by running GitLab pipelines, or by opening merge requests against a GitOps repository. The agent can now carry out offering releases and report that capability back to Waldur. Event mode is more reliable because the agent now resubscribes when the broker cancels its STOMP subscription. New guides cover running the agent in Docker and selling Ceph S3 storage.

### What's New

- **GitLab pipeline**: New generic plugin that provisions resources by running GitLab pipelines (#134).
- **GitLab pipeline**: Provision resources through merge requests to a GitOps repository (#137).
- **Core**: Carry out offering releases and report the `release_changes` capability to Waldur (#136).
- **Core / LiteLLM**: Store the initial passwords of chat accounts in Waldur (waldur/waldur-mastermind#1212).
- **Nextcloud**: Support individual user quotas.

### Improvements

- **Nextcloud**: Pre-provision user accounts before adding them to a group, and add an illustrated setup guide covering Keycloak, Nextcloud OIDC and the Waldur offering.
- **Rancher KC CRD**: Make the plugin Waldur-only, with role bindings created without members (waldur/waldur-mastermind#1424).
- **SLURM**: Expect no TRES limit in diagnostics when `limit_type` is `none` (waldur/waldur-mastermind#1370).
- **Docs**: Add guides for running the agent in Docker and for selling Ceph S3 storage, with config examples that pass the docs config check (#135).
- **Docs**: Explain why offerings that use only OIDC cannot authenticate the STOMP session.

### Bug Fixes

- **Core**: Resubscribe when the broker cancels the STOMP subscription, and document how event mode handles broker failures.
- **LDAP client**: Start TLS before binding, which covers the LDAP, LDAP roles and SLURM plugins (#130).

### Statistics

> 14 commits, 120 files changed (+13453/-4773 lines)

---

## 1.0.8-rc.19 - 2026-11-30

- **Core**: Load an offering's configuration from Waldur, including every offering of a cluster from one `configuration_source: waldur` block. Docs now cover the `site_agent` token template and the `OFFERING.MANAGE_AGENT` permission. ([#80], [#129], [waldur/waldur-mastermind#1276])
- **Core**: Manage resource API keys one by one (request, assign, cap, pause, resume, delete). Offerings that manage keys individually no longer mint default keys, and members of resources with no keys keep syncing. ([#30], [#71], [#87])
- **Core**: Add per-period spending limits and per-day usage reporting, and leave all-time limits to Waldur's pause. ([#85], [waldur/waldur-mastermind#841])
- **Core**: Apply resource option changes from UPDATE orders. Sync resource limits through the provider resource listing. ([#106], [waldur/waldur-mastermind#1253])
- **Core**: Add a one-shot usage report command.
- **Core**: Make STOMP more reliable. Messages are processed off the receiver thread and acked after handling, dropped consumers reconnect, and liveness fails while they stay down. ([#38], [#45])
- **Core**: Honour `global_proxy` in event mode, including the STOMP WebSocket, and support SOCKS proxies. Default the STOMP port from `websocket_use_tls`. ([#44], [#57], [#61])
- **Core**: Route every Waldur client through OIDC-aware auth and send personal access tokens as Bearer. ([#43], [#89])
- **Core**: Keep polling and event agents working when agent identity registration is refused or unavailable. ([#24], [waldur/waldur-mastermind#385])
- **Core**: Release offering-user accounts only when their removal is confirmed. Reserve ERRED for backend failures, and log failed user additions with their cause. ([waldur/waldur-mastermind#413], [#46], [#58])
- **Core**: Stop membership sync from removing service and course accounts. Add `preserve_unmanaged_backend_users`, and skip unchanged backend metadata writes.
- **Core**: Take STOMP message types from `waldur-api-client`. Use the `Marketplace.SiteAgent` offering type name. ([waldur/waldur-mastermind#1338], [waldur/waldur-mastermind#403])
- **Core**: Mark secret plugin settings and export a plugin catalogue for Waldur, listing connection-relevant settings. Every backend now has a settings schema. ([#79], [#114], [#53])
- **Core**: Drop Python 3.9 support. ([#122])
- **Helm**: Refuse two agents processing the same offering, and skip polled offerings in event-process reconciliation sweeps. ([waldur/waldur-mastermind#1137], [#123])
- **Image**: Build the image on `python:3.13-alpine3.24`, keep the health probe off the API client and plugin imports, and write the healthcheck in exec form. ([#88], [#31], [waldur/waldur-mastermind#1255])
- **ceph-s3**: Rework the plugin: one RGW tenant per resource (also its backend ID), users managed through RGW Admin Ops, and croit kept for statistics. RGW metering (`rgw_usage`) runs without croit. ([#105], [#107], [#109], [#110], [#126], [#127], [#108])
- **ceph-s3**: Suspend on pause and clear account IAM before termination. ([#111])
- **LiteLLM**: Add Open WebUI integration and support per-key API keys, per-key usage and key-based chat. ([#15], [#66])
- **LiteLLM**: Reset key budgets monthly and keep them across rotation. The holder's chat counts toward a key's budget, and chat usage is billed to the resource that owned the address that day. ([#73], [#97], [#75], [#72])
- **LiteLLM**: Create members as `internal_user_viewer` and mint keys as `llm_api`. Give each managed chat account its own password and act only on accounts Waldur made. Report prompt-cache tokens. ([#99], [#98], [#91])
- **Envoy AI Gateway**: Refuse every key model list except all models. ([waldur/waldur-mastermind#745])
- **k8s namespace**: Bill namespaces by consumption measured in Prometheus, and let orders set the Pod Security level or turn off quota enforcement where the offering allows. Register the backend as `k8s-namespace`. ([#6], [#95], [#94], [#93])
- **LDAP**: Write Waldur's project groups, with personal groups now optional. Project group events apply straight away, and organization slugs go into descriptions from a template. ([#41], [waldur/waldur-mastermind#626], [waldur/waldur-mastermind#649], [#68])
- **LDAP**: Take usernames and POSIX IDs from Waldur, and release accounts when a user loses their last offering access. Render welcome emails in a sandbox. ([#17], [waldur/waldur-mastermind#413], [#119])
- **LDAP roles**: Add the `ldap-roles` backend and a shared `ldap-client` package.
- **SLURM**: Pause accounts before termination, and move DefaultQOS along with the QoS swap. ([gh-109], [#16])
- **SLURM**: Keep limits and associations intact on real slurmrestd, and report the same usage in CLI and REST mode. ([#76], [#77])
- **SLURM**: Name LDAP project groups after the resolved backend ID, and add a configurable Lustre project quota ID offset. ([gh-23], [gh-24])
- **Rancher (Keycloak CRD)**: Match members by civil code and send their shared identity provider ID. Send organization and project slugs. ([waldur/waldur-mastermind#702], [waldur/waldur-mastermind#1330])
- **Rancher (Keycloak CRD)**: Import existing Rancher access and members added in Keycloak, with a dry run. ([#70], [waldur/waldur-mastermind#1337])
- **Federation**: Report privileged Waldur B accounts refused by the Identity Bridge once per cycle. ([#112])
- **Azure**: Move the Azure plugin into the agent. ([#8])
- **DigitalOcean / Harbor**: Run plugin create logic on the order path, and adopt the agent's own droplet or project on retry. ([#47], [#56])
- **CSCS DWDI**: Report usage as amount / unit factor in every backend. ([#116])
- **OKD**: Pass the CA bundle path as `ssl_ca_cert`. ([#62])
- **Docs**: Bring install, deployment, configuration and plugin docs in line with the code, and validate doc config examples in CI. ([#48], [#49], [#50], [#51], [#52], [#54])

> 152 commits, 498 files changed (+85296/-13370 lines)

---

## Unreleased

- **Ceph S3 (breaking)**: Users and accounts are managed through RGW Admin Ops only; croit's user management (`flavour: croit`, the former default) is gone, and croit is read only for `croit_usage` statistics. An offering still configured for croit fails at agent start with the migration: an RGW admin user's keys in `admin_access_key`/`admin_secret_key`, and croit's `api_url` and token moved under `croit_reporting` (with `bucket_state_file`). Existing resources need no change. `default_storage_class` is now honoured, together with `default_placement` (#127).
- **Ceph S3**: Every new resource gets an RGW tenant of its own, which becomes its backend id; the one user Waldur creates in it is `tenant$root` (an RGW account named `root` in account mode). `tenant_template` must name the resource (`{resource_uuid}` or `{resource_slug}`) and defaults to `{customer_abbreviation:.12}_{project_name:.12}_{resource_name:.20}_{resource_uuid:.8}`; `default_tenant` is refused. Existing `tenant$uid` and bare-uid backend ids keep working. Users are stamped `waldur-<resource uuid>@invalid` (#126).
- **Waldur federation**: Waldur 8.1.4 and later refuse a non-staff Identity Bridge push or removal of a staff, support or identity-manager account on Waldur B with a 403. The agent now reports this as one WARNING per user per sync cycle, with no traceback, and stops sending the user to the bridge for the rest of the cycle, across profile push, membership sync and deactivation. Other Identity Bridge failures are still logged as errors with tracebacks. The plugin README explains that these users' project roles are not synced and how to handle them (#112).
- **Helm** (breaking): The chart refuses to render with `agents.eventProcess.replicas` or `agents.orderProcess.replicas` above 1, or with either agent enabled under a strategy other than `Recreate`. Every pod processes every configured offering, so extra pods, including the old pod during a rolling update, race each other on orders and API key commands. A `helm upgrade` with such values now fails; set the replicas to 1 and the strategy to `Recreate`, and split offerings across releases to spread the load. Each agent may now set its own `agents.<name>.strategy`, which replaces the global `strategy` for that agent; the check applies to the effective strategy of event-process and order-process only, so report and membership-sync can keep scaling and use `RollingUpdate`. (waldur/waldur-mastermind#1137)
- **Core**: event-process's periodic order and API key reconciliation now skips offerings without `stomp_enabled`. Those belong to order-process, and the overlap raced it on orders pending more than 30 minutes, so event-process and order-process can now run side by side. (#123)
- **Core / SLURM**: New `BaseBackend._on_backend_resource_created` hook, called once the backend has accepted the resource's backend ID and before limits are set. SLURM now creates the LDAP project group, project directory and per-account QoS there, named after the persisted `backend_id` instead of the slug. This fixes `add_user` failing with `noSuchObject` (the order still reported DONE) for resources whose account name came from the project slug or a collision suffix, and stops the uniqueness retry from creating a group, directory or QoS for every name it rejects. Groups created under the old slug-derived name are renamed to the `backend_id` on the next add/remove of a user or on deletion, keeping their GID; a slug-derived name that is itself a live SLURM account is left alone (gh-23).
- **Packaging / Docs**: Rename the `systemd-conf/*/agent-legacy.service` units to `agent-file-logging.service`. They log to files with `StandardOutput=append:`, which needs systemd 240 or newer, so the old "legacy" name was wrong. Old raw download URLs for `agent-legacy.service` now return 404. All units now restart on failure and use a per-unit liveness heartbeat. (#50)

## 1.0.7 - 2026-09-02

### Highlights

This release promotes the 1.0.6-rc series to a stable 1.0.7 and picks up
waldur-api-client 8.1.2, keeping the agent aligned with the current Waldur
Mastermind API surface. Operators getting started also get clearer onboarding
documentation for obtaining an API token.

### Improvements

- **Core**: Upgrade `waldur-api-client` to 8.1.2 and adapt the order
  processors, test harness, federation client and SLURM/federation E2E
  suites to the updated client API.
- **Docs**: Document how to obtain the API token from the Waldur UI in the
  quickstart guide.

### Statistics

> 2 commits, 15 files changed (+103/-163 lines)

---

## 1.0.6-rc.20 - 2026-08-31

- **Core**: Migrate agent to the unified pub/sub queue (WAL-10011).
- **Nextcloud**: Add new Nextcloud plugin; delegate add_user/remove_user to batch methods.
- **LiteLLM**: Add new LiteLLM plugin (#12).
- **Envoy AI Gateway**: Add new Envoy AI Gateway plugin (WAL-10066).
- **Ceph S3**: Rename croit-s3 plugin to ceph-s3 and add a radosgw flavour (RWA-56).
- **SLURM**: Add optional slurmrestd REST API execution mode.
- **SLURM**: Add QoS-scoped associations and qos-= operator; opt-in skip of QoS swap and GrpTRESMins on dedicated QoS (WAL-10154).
- **SLURM**: Stop reparenting allocation accounts on project move and fix accounts orphaned at root after reparenting.
- **SLURM**: Match account names case-insensitively, sanitize newlines in account descriptions (#17), and skip unchanged periodic settings to avoid redundant sacctmgr calls.
- **Core**: Keep orders pending on evaluation failures and transient API errors, and extend 500 error handling to membership sync so valid resources are not marked erred.
- **Core**: Make service/course account sync best-effort and read accounts via the offering-scoped endpoint.
- **Core**: Allow omitting decreasing usage components instead of aborting the whole set_usage call, ensure 2 decimal places on usage data, and surface real past-period usage 400s (WAL-10071).
- **Core**: Gate homedirs and periodic settings on declared backend capabilities; skip homedir creation for existing home dirs (gh-15).
- **Core**: Flag backend users for removal when they leave all projects (gh-13) and fix mass user add and revoke.
- **Core**: Skip non-actionable order states in the STOMP handler and fetch offering context once per forced resources sync.
- **Core**: Fix liveness probe killing agent pods during long per-offering processing, and allow float values for the order process period.
- **Core**: Fix crash on trimmed MePermission payload from /api/users/me.
- **Core**: Report per-grant membership sync statuses and honor resource-scoped resync; group Sentry events by message for better deduplication.
- **Waldur**: Fix reporting lifetime usage as current-month usage; skip no-op limit-update orders; keep federation users consented to a sibling offering in the shared project.
- **Waldur**: Add configurable resource-limit sync direction (`limit_sync_direction`); sync project OECD code, industry flag and science sub-domain (WAL-10044); align resource end_date sync with project end_date sync (WAL-10000).
- **CSCS DWDI**: Fix month-boundary usage misattribution (WAL-10166) and add inference usage reporting.
- **Rancher KC CRD**: Fix misleading membership-sync logs, warn about unmapped role grants, and add a manual testing guide.
- **Helm**: Add ServiceAccount support to the chart.
- **Docs**: Add a Quickstart guide and document published packages, Helm chart repository and Artifact Hub verification.
- **Security**: Bump cryptography, click and pyasn1 to address OSV scanner findings.

> 85 commits, 206 files changed (+29547/-4711 lines)

---

## 1.0.5 - 2026-06-29

### Highlights

This release strengthens SLURM account management and broadens authentication options for the site agent. Operators gain finer control over how default accounts are assigned to users and can now decouple the SLURM root account from per-user default accounts. The agent can also authenticate against Waldur Mastermind using Bearer tokens, simplifying deployment in environments that don't use OIDC.

### What's New

- **SLURM**: Add a `default_account_policy` setting to control how default accounts are assigned to users.
- **Core**: Add support for Bearer token authentication against Waldur Mastermind, alongside the existing OIDC flow.

### Improvements

- **SLURM**: Decouple the SLURM root account from the user default account, allowing independent configuration of each ([ONS-1240]).

### Statistics

> 3 commits, 29 files changed (+1087/-175 lines)

---

## 1.0.5-rc.13 - 2026-06-18

- **OpenNebula**: Add support for vLLM inference VMs, including a sample offering, model-by-name selection, and component `unit_factor` applied when sizing VMs.
- **Waldur**: Add project `end_date` synchronization to the Waldur backend. ([WAL-9999])
- **Waldur**: Add project role reconciliation in polling mode to sync role changes.
- **Core**: Handle forced offering resource synchronization requests over the event channel. ([WAL-10023])
- **Core**: Touch the heartbeat file at the start of offering processing so it stays fresh during long runs.
- **Core**: Migrate agent HTTP clients (croit-s3, harbor, mup, okd, rancher, slurm) from `requests` to `httpx`. ([WAL-8954])
- **Core**: Skip `set_usage` when reported usage already matches what Waldur has, avoiding redundant updates.
- **Waldur**: Round usage to 2 decimals before reporting, and add missing fields to `WaldurBackendSettingsSchema`.
- **SLURM**: Stop `service_provider_can_create_offering_user` from blocking partition sync. ([WAL-9925])
- **SLURM**: Create missing customer/project accounts in `sync_resource_project`, and read account parent from the association rather than `show account`.
- **SLURM**: Accept bare-name output from `sacctmgr list cluster`. ([gh-12])
- **Federation**: Adopt an in-flight B-side terminate order when the resource is already terminating, and fix terminate/update orders timing out while waiting for B approval. ([WAL-9967])
- **Core**: Fix agent identity management request to follow the new SDK pattern, and bump the API client.
- **Core**: Output details of the readiness probe exception for easier diagnosis.
- Add an upgrade guide with SLURM-specific steps. ([WAL-8090])
- Fix OSV dependency scan failures.

> 44 commits, 101 files changed (+5133/-871)

---

## 1.0.4 - 2026-05-22

### Highlights

This release simplifies SLURM resource gating by removing the agent-side QoS-threshold check and relying on the `paused`/`downscaled` flags from Waldur Mastermind as the single source of truth, making pause and downscale behavior more predictable. Event-processing (STOMP) mode now keeps backend account hierarchies in sync periodically, so project structure changes propagate reliably without restarting the agent. A security alert was also cleared by bumping a transitive dependency.

### What's New

- **Federation/SLURM**: Periodically sync the backend account hierarchy while running in event-process mode, keeping project structure aligned without manual intervention ([HPCMP-487]).

### Improvements

- **SLURM**: Remove the agent-side QoS-threshold gate and rely on the `paused`/`downscaled` flags for pause and downscale decisions, simplifying configuration and making behavior consistent across polling and STOMP modes.
- **Security**: Bump `idna` to 3.15 to clear an osv-scanner alert.

### Bug Fixes

- **Core**: Preserve the offering component limit period when loading components.

### Statistics

> 5 commits, 29 files changed (+2818/-782 lines)

---

## 1.0.4-rc.14 - 2026-05-18

### Changes

- **rancher-kc-crd**: Add new CRD-driven Rancher + Keycloak sync plugin, including emitting `spec.cluster` bindings from Resource-level roles.
- **SLURM**: Support resource recovery from terminated state.
- **SLURM**: Apply offering partitions to user associations (WAL-9925).
- **SLURM**: Add optional filesystem quota support for user home directories.
- **Federation**: Handle 503 errors during Waldur federation sync (WAL-9932).
- **Federation**: Fix empty user creation in federation sync (WAL-9918).
- **MUP**: Extend CUID sync to account for already-existing backend accounts, and allow `backend_id` to store the SLURM account identifier (WAL-9909).
- **Core**: Add optional pre-flight check for order processing.
- **Core**: Implement collection of diagnostics from the site agent, including log buffering/shipping (WAL-9263).
- **Core**: Add configurable option to preserve or limit error message/traceback reporting (WAL-9910).
- **Core**: Add periodic offering user reconciliation for `event_process` mode.
- **Core**: Filter component usages by `billing_period` in the historical usage loader.
- **SLURM**: Fix account parent not updated when a project moves organization (HPCMP-487).
- **SLURM**: Fix unknown TRES keys passed to `sacctmgr` causing `BackendError`; filter TRES keys via `list_components()`.
- **SLURM**: Fix CUID-only users synced to backend before ToS acceptance, and agent skipping users in identity bridge sync.
- **Core**: Fix resource end date sync not working.
- **Core**: Fix offering users stuck in CREATING/PENDING states during membership sync.
- **Core**: Fix `username_set` event sending local name instead of CUID to the identity bridge.
- **Core**: Fix `default_homedir_umask` variable name.
- **Helm**: Fix hardcoded liveness probe timeouts across all deployments and stale-heartbeat liveness failures during long reconciliation cycles.
- **Rancher**: Fix example configs to match core config format.
- Upgrade `waldur-api-client` to 8.0.8.dev188; migrate from pre-commit to prek; add mermaid diagram validation hook; refresh plugin development and SLURM storage-quota docs.

### Statistics

> 46 commits, 120 files changed (+11734/-524 lines)

---

## 1.0.2 - 2026-04-13

### Highlights

This release introduces prepaid billing support for SLURM offerings, allowing operators to configure offerings with upfront billing instead of pay-as-you-go. Event processing mode now includes periodic order reconciliation, ensuring orders are not lost if STOMP messages are missed. The Rancher plugin gains fine-grained per-GPU-type limit control, and CI pipelines now include dependency vulnerability scanning.

### What's New

- **SLURM**: Add prepaid billing support for offerings, enabling upfront allocation-based billing as an alternative to usage-based billing.
- **Core**: Add periodic order reconciliation to event processing mode, automatically catching orders that may have been missed during STOMP event delivery.
- **Rancher**: Add per-GPU-type limit support, allowing operators to set resource limits for individual GPU types within a project.
- **CI**: Add osv-scanner dependency vulnerability scanning to the CI pipeline.

### Improvements

- **Core**: Add logging for home directory creation to improve observability during user provisioning.

### Bug Fixes

- **SLURM**: Fix sacctmgr QOS flags being passed as a single subprocess argument instead of separate arguments (WAL-9816).

### Statistics

> 6 commits, 32 files changed (+3089/−254 lines)

---

## 1.0.1-rc.11 - 2026-04-02

- **MUP**: Add initial backend mappings, usage reporting via new endpoint, and myaccessid username support (WAL-9686, WAL-9800).
- **Federation**: Sync project description and effective_id between Waldur instances.
- **Federation**: Add configurable `end_date_sync_direction` setting.
- **Federation**: Filter identity bridge payloads by allowed fields.
- **SLURM**: Create associations on `username_set` offering user message to avoid race conditions.
- **SLURM**: Add default account setting to customer account.
- **K8s-ut-namespace**: Align with latest managed-namespace-operator and add `cr_user_identity_lowercase` setting.
- **K8s-ut-namespace**: Remove usage reporting due to missing cross-namespace access.
- **Core**: Add Elastic APM integration support (WAL-8988).
- **Core**: Improve order processing logging for easier debugging.
- **Core**: Fix readiness probe to use authenticated endpoint.
- **Core**: Fix historical usage loader.
- **SLURM**: Fix mapped component usage reporting (WAL-9815).
- **CSCS-DWDI**: Fix inodes component name and Keycloak secure token refresh.
- **CSCS-DWDI**: Report zero usage when API returns no data for an account.
- **Federation**: Fix resource limits being overridden during event processing.
- **Federation**: Fix identity bridge writing CUID as offering user username.
- **Release**: Add RC release support with `-rc.N` format.

> 34 commits, 67 files changed (+5571/-911 lines)

---

## 1.0.0 - 2026-03-20

### Highlights

This release adds Keycloak SAML integration for the OpenNebula VDC plugin, enabling SSO-based user provisioning through Keycloak identity providers. SLURM operators can now scope commands to specific clusters in multi-cluster environments. The core agent is also more resilient, with fixes for liveness probe timeouts and improved federation identity handling.

### What's New

- **OpenNebula**: Add Keycloak SAML integration for VDC provisioning, including automatic group mapping and end-to-end setup documentation ([WAL-9218]).
- **SLURM**: Add cluster filtering to `sacctmgr` and `sacct` commands for multi-cluster deployments.
- **Core**: Make backend ID retry count configurable.

### Improvements

- **Core**: Downgrade remote Waldur version fetch failure to debug level to reduce log noise when the target instance restricts `/api/version/`.

### Bug Fixes

- **Core**: Fix liveness probe failures by replacing blocking sleeps with tick-based main loops.
- **Federation**: Fix URL construction and identity bridge payload in the Waldur federation client.
- **Federation**: Fix user identity resolution in the Waldur federation backend.
- **SLURM**: Fix parent account quoting in `sacctmgr` commands.

> 12 commits, 72 files changed (+4275/−684 lines)

---

## 0.9.9 - 2026-03-11

### Highlights

This release introduces the new **LDAP username management plugin**, enabling automated LDAP account provisioning with welcome email notifications for SLURM-based sites. Plugins can now control order approval via the new `evaluate_pending_order` hook, and all deployments benefit from lighter health checks and reduced API bandwidth through field-level filtering.

### What's New

- **LDAP**: Add LDAP username management plugin with account creation, password generation, and configurable welcome email notifications (HTML and plain text templates).
- **SLURM**: Extend backend to delegate username operations to the LDAP plugin, including `waldur_username_attribute` support for flexible user identity mapping.
- **Core**: Add `evaluate_pending_order` hook allowing plugins to programmatically approve or reject pending orders before processing.
- **SLURM**: Add E2E tests for periodic usage policies.

### Improvements

- **Core**: Replace heavy diagnostics probe with a lightweight `/healthz` endpoint across all deployment modes (event processing, order processing, membership sync, reporting).
- **Core**: Limit API GET requests to only the fields used in code, reducing payload sizes and improving performance.
- **Core**: Pass cluster filter to historical usage queries for more accurate multi-period reporting.
- **Federation**: Remove deprecated `target_stomp_offering_uuid` configuration and fix STOMP subscription handling.
- **Federation**: Fix Waldur-to-Waldur membership sync and stabilise integration tests.

### Bug Fixes

- **CSCS-DWDI**: Fix `storage_inodes` condition that never matched due to incorrectly chained `in` operators.
- **Docs**: Fix outdated and inaccurate plugin documentation across all README files and plugin metadata.

### Statistics

> 11 commits, 94 files changed (+8297/−614 lines)

---

## 0.9.8 - 2026-03-06

This release delivers a targeted fix for a data integrity issue in the Waldur Python SDK dependency. Operators who encountered errors related to nullable foreign key fields will benefit from this update.

### Bug Fixes

- **Core**: Bump Waldur Python SDK to resolve a nullable foreign key handling issue.

### Statistics

> 1 commit, 2 files changed (+5/-5 lines)

---

## 0.9.7 - 2026-03-06

This release adds new configuration options for the federation and Kubernetes namespace plugins, making user resolution and user synchronization behavior more flexible for operators. Resource limit handling is also improved with automatic unit factor conversion in the core backend. Additionally, offering component updates are now more accurate, and the codebase is cleaner with SLURM-specific logic removed from shared code.

### What's New

- **Federation**: Add configurable `user_resolve_method` setting to the Waldur federation plugin, allowing operators to control how users are resolved during synchronization.
- **K8s-ut-namespace**: Add `sync_users_to_cr` setting to optionally control whether users are synchronized to cluster roles.
- **Core**: Add `unit_factor` conversion support to `BaseBackend.set_resource_limits`, enabling backends to correctly scale resource limit values.

### Improvements

- **Core**: Update limit-type offering components instead of skipping them, improving accuracy of component state synchronization.
- **Core**: Remove SLURM-specific references from generic agent code, making the shared processing layer properly backend-agnostic.
- **Core**: Update Waldur Python client to the latest version.

### Bug Fixes

- **Core**: Fix incorrect log level in the username management backend.

> 7 commits, 18 files changed (+633/-106 lines)

---

Now I have the full picture. Here's the changelog entry:

## 0.9.6 - 2026-03-03

### Highlights

This patch release ensures that sparse field selection for Waldur API resource queries includes all fields required by processors. Previously, missing fields (such as slug identifiers and offering backend ID) could cause failures or incomplete data during membership and report processing.

### Bug Fixes

- **Core**: Add missing fields (`slug`, `project_slug`, `customer_slug`, `offering_backend_id`) to sparse resource field selection in membership and report processors, preventing potential data gaps during synchronization.

### What's New

- **Core**: Add comprehensive test coverage for processor field selection to validate that all required resource fields are included in API queries.

> 1 commit, 2 files changed (+242/-0 lines)

---

## 0.9.5 - 2026-03-03

### Highlights

This patch release improves deployment reliability by fixing Helm chart issues and adding a comprehensive helm-unittest test suite to catch template regressions early. It also resolves a crash that occurred when the username management backend plugin was not installed.

### Bug Fixes

- **Core**: Fix KeyError when the username management backend plugin is not installed.
- **Helm**: Fix Helm chart template issues across all deployment manifests (order processing, event processing, membership sync, and reporting).

### Improvements

- **Helm**: Add helm-unittest test suite covering all deployment templates, secrets, helpers, and value combinations.

### Statistics

> 2 commits, 18 files changed (+949/−24 lines)

---

## 0.9.4 - 2026-03-02

### Highlights

This release dramatically reduces Waldur API load — polling cycles now make ~80% fewer API calls thanks to aggressive caching and bulk usage endpoints. Federation operators gain real-time username synchronization from a remote Waldur instance via STOMP, eliminating the need for manual user mapping. Several reliability fixes address STOMP connection stability, order processing correctness, and month-boundary usage reporting.

### What's New

- **Federation**: Add offering user username sync from a remote Waldur instance with real-time STOMP event subscription.
- **CI**: Add end-to-end integration test pipeline using a Docker-in-Docker Waldur stack, enabling automated STOMP and API tests against a live environment.
- **Release tooling**: Add `release.sh` orchestrator, `bump_versions.py` auto-discovery, and changelog generation scripts, replacing hardcoded CI version bumps.

### Improvements

- **Core**: Reduce API calls per polling cycle by ~80% through response caching across processor methods.
- **Core**: Use bulk `set_user_usages` endpoint to batch per-user usage reporting into a single API call.
- **Rancher**: Switch usage reporting to `ResourceQuota status.used` for accurate actual-usage figures.

### Bug Fixes

- **Core**: Fix order processing skipping resource creation when `order.backend_id` is set by external systems (e.g. SharePoint) by gating async order tracking behind a `supports_async_orders` backend capability flag.
- **Core**: Fix STOMP heartbeat misconfiguration that caused spurious reconnects every ~30 seconds.
- **Core**: Fix month-boundary race condition in usage reporting that could attribute usage to the wrong period.
- **Rancher**: Fix backend overwriting resource quotas with hardcoded defaults instead of preserving existing values.
- **Release**: Fix release script to regenerate `uv.lock` after version bumps so Docker builds use correct workspace package versions.

> 16 commits, 74 files changed (+10,217/−541 lines)

---

## 0.9.2 - 2026-02-24

### Highlights

Patch release fixing a CI publishing gap for recently added plugins.

### Bug Fixes

- **CI**: Add missing version bump for digitalocean and opennebula plugins in CI publish job.

> 1 commit, 1 file changed (+4 lines)

---

## 0.9.1 - 2026-02-24

### Highlights

A reliability-focused release that hardens STOMP reconnection, fixes SLURM edge cases, and adds the k8s-ut-namespace plugin for Kubernetes ManagedNamespace provisioning. The offering user state machine is now more robust with proper handling of error and cross-transition states.

### What's New

- **Kubernetes**: Add k8s-ut-namespace backend plugin for ManagedNamespace provisioning.
- **Core**: Add multi-period usage reporting support.
- **Core**: Move historical usage loader from SLURM plugin to core for reuse by other plugins.
- **Core**: Extend `load_components_to_waldur()` to pass all OfferingComponentRequest fields.
- **Helm**: Add writable `/tmp` to Helm deployments and report zero usage for idle resources.

### Improvements

- **Core**: Close offering user state machine gaps: handle ERROR_CREATING, cross-transitions, and `set_validation_complete` (EFP-56079).
- **CI**: Add release version bumping for keycloak-client and k8s-ut-namespace plugins.

### Bug Fixes

- **STOMP**: Fix reconnection storm with exponential backoff and cascade prevention (HPCMP-407).
- **SLURM**: Handle sacctmgr "Nothing modified" response on unchanged limits (HPCMP-438).
- **SLURM**: Protect agent against SLURM emulator binaries shadowing real commands.
- **SLURM**: Fix tests to match absolute bin path resolution.

> 13 commits, 61 files changed (+5530/-732 lines)

---

## 0.9.0 - 2026-02-18

### Highlights

Major feature release adding the OpenNebula plugin for VDC and VM management, an identity bridge for Waldur federation username management, and passthrough attributes for federation orders. MQTT support has been fully removed in favor of STOMP.

### What's New

- **OpenNebula**: Add OpenNebula plugin with VDC and VM management support.
- **Federation**: Add identity bridge username management backend for Waldur federation.
- **Federation**: Support passthrough_attributes for Waldur federation orders.

### Improvements

- **Core**: Remove MQTT support in favor of STOMP.

> 4 commits, 75 files changed (+11328/-1024 lines)

---

## 0.8.9 - 2026-02-11

### Highlights

Adds Waldur-to-Waldur federation with non-blocking order processing via STOMP, and hardens SLURM command execution against invalid flags.

### What's New

- **Federation**: Add Waldur federation with non-blocking orders and target STOMP.
- **SLURM**: Sync service and course accounts on resource creation.

### Bug Fixes

- **SLURM**: Guard against invalid SLURM command flags in `_execute_command`.
- **SLURM**: Fix sacct command call.
- **CI**: Add waldur plugin to CI publish job version bumping.

> 5 commits, 26 files changed (+3694/-217 lines)

---

## 0.8.7 - 2026-02-09

### Highlights

Patch release fixing Rancher role setting and improving exception reporting.

### Bug Fixes

- **Rancher**: Fix role setting.
- **Core**: Fix exception details reporting.

> 2 commits, 10 files changed (+385/-61 lines)

---

## 0.8.6 - 2026-02-06

### Highlights

The largest release in recent history. Migrates the agent to structured JSON logging, adds the Waldur-to-Waldur federation plugin and the DigitalOcean/libcloud plugin, introduces unit factor reporting, and makes usage accounting timezone-aware. Includes substantial improvements to SLURM diagnostics and CI test coverage.

### What's New

- **Waldur**: Add Waldur-to-Waldur federation backend plugin (WAL-9658).
- **DigitalOcean**: Move DigitalOcean/libcloud backend to agent (WAL-7840).
- **Core**: Migrate agent to structured JSON logging (WAL-9095).
- **Core**: Introduce `unit_factor_reporting` for component usage.
- **Core**: Log version information at agent startup.
- **SLURM**: Add SLURM diagnostics CLI tool.
- **SLURM**: Report executed SLURM commands to Mastermind.

### Improvements

- **Core**: Use ObservableObjectTypeEnum for STOMP handler routing (HPCMP-421).
- **Core**: Propagate configured timezone to backends for usage accounting.
- **Core**: Make `get_usage_report` timezone-aware.
- **Core**: Validate `service_provider_can_create_offering_user` in membership sync.
- **CI**: Improve test coverage info collection and CI test jobs.
- **Docs**: Update documentation for plugin creation.

### Bug Fixes

- **SLURM**: Fix limit values.
- **SLURM**: Fix resource creation flow.
- **CSCS-DWDI**: Fix compute plugin.
- **Tests**: Fix FakeDatetime JSON serialization in membership sync tests.

> 26 commits, 68 files changed (+10392/-314 lines)

---

## 0.8.5 - 2026-01-27

### Highlights

Dependency bump for waldur-api-client.

### Improvements

- **Core**: Bump waldur-api-client.

> 1 commit, 2 files changed (+8/-7 lines)

---

## 0.8.4 - 2026-01-27

### Highlights

Integrates the agent with event subscription queues for faster order processing, and includes multiple fixes to the CSCS DWDI storage plugin and SLURM limit handling.

### What's New

- **Core**: Integrate agent with event subscription queues.

### Improvements

- **Core**: Bump waldur-api-client to 7.9.8.
- **Core**: Add guard for empty backend IDs.

### Bug Fixes

- **SLURM**: Fix limit value types.
- **SLURM**: Fix limit update logging.
- **CSCS-DWDI**: Fix storage format issues and backend reporting.

> 11 commits, 15 files changed (+1247/-464 lines)

---

## 0.8.3 - 2026-01-16

### Highlights

Fixes Pydantic compatibility issues in the CSCS DWDI plugin and adds configurable log level support.

### Improvements

- **Core**: Allow setting log level via config file.

### Bug Fixes

- **CSCS-DWDI**: Fix Pydantic model access — convert to dictionary for element access in newer Pydantic versions.
- **CSCS-DWDI**: Apply same Pydantic fixes to storage backend.

> 6 commits, 9 files changed (+117/-31 lines)

---
