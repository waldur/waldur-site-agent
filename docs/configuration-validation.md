# Configuration Validation

The agent validates its YAML configuration with Pydantic when it starts. This page says what is
checked, which problems stop the agent and which only log a warning, how to read the errors, and
what loading the file does **not** catch. The last section is for plugin authors who want their
plugin's settings validated.

## What happens when the file is loaded

First the top-level keys are checked (**fatal**). Then, for every offering, in this order:

1. Plugin-specific component fields are checked against the plugin's component schema, if the
   plugin registered one under the offering's `backend_type` (**warning only**).
2. Each entry under `backend_components` is checked against the core component model (**fatal**).
3. `backend_settings` is checked against the plugin's settings schema, if the plugin registered one
   under the offering's `backend_type` (**warning only**).
4. The offering itself is checked (**fatal**).

Loading stops at the first model that fails, so a file with problems in several places reports
them one place at a time.

### Fatal: the agent does not start

<!-- pyml disable-num-lines 12 line-length -->
| Check | Rule |
| ----- | ---- |
| Required offering keys | `name`, `waldur_api_url`, `waldur_offering_uuid`, `backend_type` |
| Credentials | `waldur_api_token`, or all three of `oidc_token_url`, `oidc_client_id`, `oidc_client_secret`; a partial OIDC set is rejected even when a token is also set |
| STOMP and OIDC | `stomp_enabled: true` requires `waldur_api_token` |
| URLs | `waldur_api_url` and `oidc_token_url` must start with `http://` or `https://`; a missing trailing `/` on `waldur_api_url` is added |
| Components | `measured_unit`, `accounting_type` and `label` are required; `accounting_type` is one of `usage`, `limit`, `one` |
| `timezone` | must be a known IANA zone name |
| `log_level` | one of `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL` (any case) |
| `reporting_periods` | integer from 1 to 12 |
| `api_key_final_report_days` | integer from 0 to 28 |
| `sentry_dsn`, `elastic_apm_server_url` | a valid URL when set (an empty string means unset) |
| `log_shipping` | `ship_interval_seconds` ≥ 10, `buffer_size_mb` ≥ 1 |

`backend_type` is lowercased on load.

### Warning only: the agent starts anyway

A plugin settings or component schema failure is logged and the agent continues with the values
exactly as written:

<!-- pyml disable-num-lines 3 line-length -->
```text
{"event": "Plugin schema validation failed for slurm settings: 1 validation error for SlurmBackendSettingsSchema\ndefault_account\n  Field required [type=missing, ...]", "level": "warning", "logger": "waldur_site_agent.backend", ...}
```

Treat these warnings as errors: the backend usually fails later, when it first reads the setting.

### Not checked at all

- **Unknown keys are ignored** at the top level and inside offerings, so a misspelt optional key
  silently keeps its default. Unknown keys inside a component are kept and passed to the backend
  (plugins use them for their own component fields) — a misspelt one is simply never read. Plugin
  settings schemas may allow extra keys too; the SLURM one does.
- **`*_backend` names are not checked on load.** An unregistered name such as `cscs-dwdi` (the
  registered ones are `cscs-dwdi-compute`, `-storage` and `-inference`) logs
  `Unsupported backend type for reporting_backend: …` when that process starts. An offering with no
  `*_backend` at all is silently skipped by `order_process`; `membership_sync` logs
  `Unable to create backend for <offering>` for it, and `report` stops the whole process with
  that error.
- **Nothing is contacted.** Credentials, the offering UUID and the backend are not tried until the
  agent runs. `waldur_site_diagnostics -c <config>` tries them: it queries Waldur with each
  offering's credentials and runs the order processing backend's diagnostics. It exits 1 when those
  backend diagnostics fail or `cluster_name` does not match the offering's `backend_id`. Waldur
  errors are logged; if the offering itself cannot be fetched (rejected token, unknown UUID) the
  command then stops with a traceback, so read the output rather than relying on the exit status.

## Reading the errors

A fatal error is raised as `ValueError: Configuration validation failed:` followed by Pydantic's
report, which names the model, the field and the reason:

<!-- pyml disable-num-lines 5 line-length -->
```text
ValueError: Configuration validation failed: 1 validation error for Offering
waldur_api_url
  Value error, waldur_api_url must start with http:// or https:// [type=value_error, input_value='waldur.example.com/api/', input_type=str]
```

The model name tells you where to look:

| Model in the message | Where the problem is |
| -------------------- | -------------------- |
| `RootConfiguration` | a top-level key (`timezone`, `log_level`, …) |
| `Offering` | an offering key; a rule over several keys has no field line, only the message |
| `BackendComponent` | an entry under `backend_components` |

Messages for the cross-field rules:

<!-- pyml disable-num-lines 5 line-length -->
```text
Value error, Either waldur_api_token or all of oidc_token_url, oidc_client_id, oidc_client_secret must be set
Value error, oidc_token_url, oidc_client_id and oidc_client_secret must be set together; only some of them are set
Value error, stomp_enabled requires waldur_api_token: the STOMP session is authenticated with the static API token, which an OIDC-only offering does not have. Use polling mode or configure waldur_api_token.
```

A missing required key reads `Field required [type=missing, …]` under the key's name; an invalid
`accounting_type` reads `Input should be 'usage', 'limit' or 'one'`.

## For plugin authors: validation schemas

A plugin can validate its own `backend_settings` and its plugin-specific component fields by
registering Pydantic models. Schemas are looked up by the offering's **`backend_type`** only —
not by `order_processing_backend`, `membership_sync_backend` or `reporting_backend` — so register
the schema under the name operators put in `backend_type`.

### Base classes

Both base classes live in `waldur_site_agent.common.plugin_schemas` and forbid unknown fields by
default (`extra="forbid"`), so a typo in a plugin key is reported:

- `PluginBackendSettingsSchema` validates the whole `backend_settings` mapping.
  `HomedirSettingsSchema` extends it with the home-directory settings core reads
  (`enable_user_homedir_account_creation`, `default_homedir_umask`, `homedir_base_path`,
  `homedir_quota`); inherit from it if your backend creates home directories.
- `PluginComponentSchema` validates only the component fields the core model does not know. Core
  strips `measured_unit`, `unit_factor`, `accounting_type`, `label` and the other core fields
  before calling it, so the schema declares just the plugin's own fields.

The Waldur federation plugin is a working example:

```python
from pydantic import Field

from waldur_site_agent.common.plugin_schemas import (
    PluginBackendSettingsSchema,
    PluginComponentSchema,
    TargetComponentConfig,
)


class WaldurComponentSchema(PluginComponentSchema):
    target_components: dict[str, TargetComponentConfig] = Field(
        default_factory=dict,
        description="Mapping of target component names to conversion config.",
    )


class WaldurBackendSettingsSchema(PluginBackendSettingsSchema):
    target_api_url: str = Field(..., description="Base URL for the target Waldur B API endpoint")
    target_api_token: str = Field(..., description="Authentication token for Waldur B API")
    # ... further settings
```

### Registering the schemas

In the plugin's `pyproject.toml`, under the same name as the backend entry point:

```toml
[project.entry-points."waldur_site_agent.component_schemas"]
waldur = "waldur_site_agent_waldur.schemas:WaldurComponentSchema"

[project.entry-points."waldur_site_agent.backend_settings_schemas"]
waldur = "waldur_site_agent_waldur.schemas:WaldurBackendSettingsSchema"
```

### What validation does with your schema

- On success, `backend_settings` is replaced by `model_dump(exclude_unset=True)` of your model, so
  defaults declared in the schema are **not** filled in — read them with a default in the backend
  too.
- On failure, the error is logged as a warning and the raw values are passed through unchanged
  (see [Warning only](#warning-only-the-agent-starts-anyway)). Do not rely on the schema to stop a
  misconfigured agent; raise a `BackendError` from the backend's constructor for settings it
  cannot work without.

### Secret settings and roles: the plugin catalogue

Waldur keeps an offering's non-secret backend settings itself and generates the agent
configuration from them, so it needs to know two things about every plugin before any agent
connects:

- **Which settings are secrets.** Mark every field that holds a credential — a password, token,
  client secret or private key — with the `SECRET` marker. Parsing is unchanged; the marker only
  appears in the field's JSON Schema as `"secret": true`. Waldur refuses to store marked fields,
  and they stay in the agent's configuration file.

  ```python
  from waldur_site_agent.common.plugin_schemas import SECRET, CommonBackendSettingsSchema

  class MyBackendSettingsSchema(CommonBackendSettingsSchema):
      api_url: str = Field(..., description="API base URL")
      api_token: str = Field(..., description="Admin API token", json_schema_extra=SECRET)
  ```

  `tests/test_plugin_catalogue.py` fails for a field whose name contains `secret`, `password`,
  `passwd`, `token`, `credentials` or `key` and that is not marked. A field that only looks like
  one (a token URL, a path to a token file, the *name* of a Kubernetes Secret) goes in its
  `NOT_SECRET` list with the reason.
- **Which settings are sensitive.** Mark with the `SENSITIVE` marker every non-secret field that
  decides
  - where the agent connects, and so where its credentials go: URLs, URIs, hosts, ports,
    endpoints, proxies, TLS verification and STARTTLS switches, kubeconfig files and contexts,
    namespaces and realms;
  - what it reads, writes, runs or installs, on its own host — file and directory paths, binary
    paths such as `slurm_bin_path`, `execution_mode`, the owner, mode and ACLs it sets as root,
    templates it renders — or on customers' machines: cloud-init user data, SSH keys, firewall
    rules, VM templates;
  - what access it grants: roles and role maps, groups and group name templates, the DNs and OUs
    it writes under, UID/GID ranges, how it matches users, partitions and QoS.

  The marker appears in the JSON Schema as `"sensitive": true`. Waldur stores these settings but
  limits who may change them. A secret is marked `SECRET` only, never both. A setting where `""`
  would mean something else than unset takes `NonEmptyStr`.

  ```python
  from waldur_site_agent.common.plugin_schemas import SECRET, SENSITIVE, CommonBackendSettingsSchema

  class MyBackendSettingsSchema(CommonBackendSettingsSchema):
      api_url: str = Field(..., description="API base URL", json_schema_extra=SENSITIVE)
      api_token: str = Field(..., description="Admin API token", json_schema_extra=SECRET)
  ```

  `tests/test_plugin_catalogue.py` fails for a field of a settings or component schema, nested
  ones included, whose name (split at underscores and camelCase humps) has a word such as `url`,
  `host`, `port`, `path`, `file`, `mode`, `template`, `owner`, `role`, `group`, `dn` or `ssh`, and
  that is neither marked nor listed with a reason in its `NOT_SENSITIVE` list. Declare every key
  the backend reads: an undeclared key of an open schema is invisible to the catalogue, and
  Waldur treats a change to it as sensitive.
- **Which roles a backend can fill.** `BaseBackend.supported_roles` defaults to order processing,
  membership sync and reporting. A backend that only reports usage narrows it:

  ```python
  supported_roles: ClassVar[tuple[BackendRole, ...]] = (BackendRole.REPORTING,)
  ```

`waldur_site_export_plugin_catalogue [-o FILE]` writes the catalogue of the installed plugins as
JSON: for each entry point its package, version, roles, settings and component JSON Schemas, and
the dotted paths of its secret settings (`keycloak.keycloak_password` for a nested model), of
its sensitive ones (`keycloak.keycloak_url`) and of its sensitive component fields
(`sensitive_component_settings`). CI
publishes it as the `plugin-catalogue.json` artifact of the `Export plugin catalogue` job on
`main` and on tags, which is where Waldur takes it from.

Beside the plugins it carries `core_component_schema` (from `catalogue_version` 2): the component
fields the agent core reads for any backend, `unit_factor_reporting` (above 0), `decimal_places`
(0 or more) and `usage_rounding` (`nearest` or `up`). Waldur checks every entry of an offering's
`backend_components` against it, whichever backends the offering uses, so a value the agent would
not take is refused when it is saved. A plugin's component schema describes only what the plugin
adds. It may still constrain a core field where the plugin needs more: ceph-s3's limits
`unit_factor_reporting` on the storage component to above 1 and at most 2^60, the range its
backend enforces. Keep such a schema open (`extra="allow"`), since the core fields sit in the same
component; the agent itself leaves the core fields to `BackendComponent`.

### Python 3.10 compatibility

Plugins must run on Python 3.10. Set `model_config = ConfigDict(...)` rather than a
`ClassVar` dict, and write `X | None` / `X | Y` rather than `Optional[X]` / `Union[X, Y]` in
field annotations.
