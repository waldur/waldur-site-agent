# Waldur Site Agent

A stateless Python application that synchronizes data between Waldur Mastermind and service provider
backends. Manages account creation, usage reporting, and membership synchronization across different cluster
management systems.

## Architecture

The agent uses a **uv workspace architecture** with pluggable backends:

- **Core Package**: `waldur-site-agent` (base classes, common utilities)
- **Plugin Packages**: Standalone backend implementations under `plugins/` (see table below)

### Agent Modes

- `order_process`: Fetches orders and pending resource API key commands from Waldur and manages
  backend resources
- `report`: Reports usage data from backend to Waldur
- `membership_sync`: Synchronizes user memberships
- `event_process`: Event-based processing using STOMP

## Installation

The core agent and every plugin are published to PyPI. The core package contains
no backends, so install it together with the plugins you need — all packages share
the same version number, so keep them in sync. `waldur-site-agent-basic-username-management`
provides the default username backend (`base`); include it unless the offering sets
another `username_management_backend`:

```bash
pip install waldur-site-agent waldur-site-agent-slurm waldur-site-agent-basic-username-management
```

See the [plugin table](#plugins) below for the full list of published packages.

For Kubernetes, released Helm charts are published to a chart repository hosted
on GitHub Pages:

```bash
helm repo add waldur https://waldur.github.io/waldur-site-agent
helm repo update
helm search repo waldur/waldur-site-agent --versions
helm install waldur-site-agent waldur/waldur-site-agent
```

Release candidates are pre-release versions — add `--devel` to see and install
them. Configurable values are documented in the
[chart README](https://github.com/waldur/waldur-site-agent/blob/main/helm/waldur-site-agent/README.md).

## Usage

```bash
waldur_site_agent -m <mode> -c <config-file>
```

- `-m`, `--mode`: `order_process` (default), `report`, `membership_sync` or `event_process`
- `-c`, `--config-file`: path to the configuration file (default
  `waldur-site-agent-config.yaml` in the working directory)

### Command-line tools

<!-- pyml disable-num-lines 14 line-length -->
| Command | Purpose |
| ------- | ------- |
| `waldur_site_agent` | Run the agent in one mode |
| `waldur_site_diagnostics` | Check the configuration, Waldur access and the order processing backend; see [Validation](docs/configuration.md#validation) for what it checks |
| `waldur_site_load_components` | Create the offering's components in Waldur from `backend_components` |
| `waldur_site_healthz` | Liveness (heartbeat age) and readiness (Waldur reachable) probe for containers |
| `waldur_site_create_homedirs` | Create home directories for the offering's users |
| `waldur_sync_offering_users` | Run username generation and state transitions for the offering users once |
| `waldur_sync_resource_limits` | Reconcile resource limits once — by default the backend's limits are written to Waldur |
| `waldur_site_test_order` | Generate an order from a template and run it through a mock (or, with `--use-real-backend`, the real) backend |
| `waldur_site_load_historical_usage` | Backfill historical usage into Waldur |
| `waldur_site_agent_software_catalog` | Collect the software catalogue now and publish it to Waldur, or print it with `--dry-run` |
| `waldur_site_report` | Run one usage report and exit |
| `waldur_site_export_plugin_catalogue` | Write the catalogue of installed plugins (roles, settings and component schemas, secret settings) that Waldur vendors; see [Secret settings and roles](docs/configuration-validation.md#secret-settings-and-roles-the-plugin-catalogue) |

The utility commands accept `-c` for the configuration file like the agent does;
`waldur_site_healthz` spells it `--config-file` (plus `--max-age`, `--heartbeat-path` and
`--liveness-only`). Run any of them with `--help`.

`waldur_site_report` runs the same usage report as `-m report` and then exits. The exit
status is non-zero when any offering fails. Schedule it from cron or a systemd timer in
place of the long-running report agent, not next to it.

## Logging

The agent emits structured logs in JSON format to stdout. This applies to both the core
agent and CLI tools.

Example log entry:

<!-- pyml disable-num-lines 3 line-length -->
```json
{"event": "Running agent in order_process mode", "level": "info", "logger": "waldur_site_agent.backend", "timestamp": "2026-02-03T14:02:35.551020+00:00"}
```

The level is set by `log_level` in the configuration file (default `INFO`).

### Environment Variables

- `WALDUR_SITE_AGENT_ORDER_PROCESS_PERIOD_MINUTES`: order processing period (default 5)
- `WALDUR_SITE_AGENT_REPORT_PERIOD_MINUTES`: reporting period (default 30)
- `WALDUR_SITE_AGENT_MEMBERSHIP_SYNC_PERIOD_MINUTES`: membership sync period (default 5)
- `WALDUR_SITE_AGENT_RECONCILIATION_PERIOD_MINUTES`: `event_process` reconciliation period (default 60)
- `WALDUR_SITE_AGENT_STOMP_UNHEALTHY_AFTER_MINUTES`: how long a STOMP consumer may stay down before
  liveness fails (default 15)
- `WALDUR_SITE_AGENT_HEARTBEAT_PATH`: liveness heartbeat file (default
  `/tmp/waldur-site-agent-heartbeat`)
- `SENTRY_ENVIRONMENT`: Sentry environment name

See [Environment Variables](docs/configuration.md#environment-variables) for details.

## Development

```bash
# Install dependencies
uv sync --all-packages

# Run tests
uv run pytest

# Format and lint code
uvx prek run --all-files

# Load components into Waldur
waldur_site_load_components -c <config-file>
```

## Releasing

```bash
./scripts/release.sh 0.10.0
# Review the commit, then push:
git push origin main --tags
```

See the [Releasing Guide](docs/releasing.md) for details on
version bumping, changelog generation, and what CI does after
you push.

## Documentation

For operators deploying the agent:

- [Quickstart](docs/quickstart.md) - the fastest path from a fresh install to a running, verified agent
- [Installation Guide](docs/installation.md)
- [Configuration Reference](docs/configuration.md)
- [Configuration Validation](docs/configuration-validation.md) - what is checked on load, which errors
  stop the agent, and how to read them
- [Deployment Guide](docs/deployment.md)
- [Running in Docker](docs/docker.md) - the container image, one container per mode, TLS and health checks
- [Selling Ceph S3 storage](docs/ceph-s3-guide.md) - a walkthrough from cluster preparation to a consumer's first upload
- [Reliability and Recovery](docs/reliability.md) - what heals by itself, how fast, what needs a person
  and what to watch
- [Event Mode: Broker Failures and Recovery](docs/event-mode-broker-failures.md) - what the agent does
  when RabbitMQ or its queue fails, how long recovery takes, and what it logs
- [Upgrading Guide](docs/upgrading.md)
- [Username Management](docs/offering-users.md)
- [SLURM Usage Reporting Setup](docs/slurm-usage-reporting-setup.md)

For contributors:

- [Architecture & Plugin Development](docs/architecture.md)
- [Type checking](docs/type-checking.md)
- [Releasing Guide](docs/releasing.md)

## Plugins

<!-- BEGIN PLUGIN TABLE -->
<!-- pyml disable-num-lines 25 line-length -->
| Plugin | PyPI package | Description |
| ------ | ------------ | ----------- |
| [azure](plugins/azure/README.md) | [`waldur-site-agent-azure`](https://pypi.org/project/waldur-site-agent-azure/) | Azure virtual machines plugin |
| [basic_username_management](plugins/basic_username_management/README.md) | [`waldur-site-agent-basic-username-management`](https://pypi.org/project/waldur-site-agent-basic-username-management/) | Basic username management plugin |
| [ceph-s3](plugins/ceph-s3/README.md) | [`waldur-site-agent-ceph-s3`](https://pypi.org/project/waldur-site-agent-ceph-s3/) | Ceph S3 storage through RGW Admin Ops; usage from croit or RGW |
| [cscs-dwdi](plugins/cscs-dwdi/README.md) | [`waldur-site-agent-cscs-dwdi`](https://pypi.org/project/waldur-site-agent-cscs-dwdi/) | CSCS-DWDI reporting plugin |
| [digitalocean](plugins/digitalocean/README.md) | [`waldur-site-agent-digitalocean`](https://pypi.org/project/waldur-site-agent-digitalocean/) | DigitalOcean plugin |
| [envoy-ai-gateway](plugins/envoy-ai-gateway/README.md) | [`waldur-site-agent-envoy-ai-gateway`](https://pypi.org/project/waldur-site-agent-envoy-ai-gateway/) | Envoy AI Gateway (API keys + usage reporting) plugin |
| [gitlab-pipeline](plugins/gitlab-pipeline/README.md) | [`waldur-site-agent-gitlab-pipeline`](https://pypi.org/project/waldur-site-agent-gitlab-pipeline/) | GitLab plugin (provisions resources by running pipelines or opening merge requests) |
| [harbor](plugins/harbor/README.md) | [`waldur-site-agent-harbor`](https://pypi.org/project/waldur-site-agent-harbor/) | Harbor container registry plugin |
| [k8s-ut-namespace](plugins/k8s-ut-namespace/README.md) | [`waldur-site-agent-k8s-ut-namespace`](https://pypi.org/project/waldur-site-agent-k8s-ut-namespace/) | Kubernetes ManagedNamespace plugin (backends `k8s-namespace`, `k8s-ut-namespace`) |
| [keycloak-client](plugins/keycloak-client/README.md) | [`waldur-site-agent-keycloak-client`](https://pypi.org/project/waldur-site-agent-keycloak-client/) | Shared Keycloak client for Waldur Site Agent plugins |
| [ldap](plugins/ldap/README.md) | [`waldur-site-agent-ldap`](https://pypi.org/project/waldur-site-agent-ldap/) | LDAP plugin |
| [ldap-client](plugins/ldap-client/README.md) | [`waldur-site-agent-ldap-client`](https://pypi.org/project/waldur-site-agent-ldap-client/) | Shared LDAP client for Waldur Site Agent plugins |
| [ldap-roles](plugins/ldap-roles/README.md) | [`waldur-site-agent-ldap-roles`](https://pypi.org/project/waldur-site-agent-ldap-roles/) | LDAP role-driven group membership sync plugin |
| [litellm](plugins/litellm/README.md) | [`waldur-site-agent-litellm`](https://pypi.org/project/waldur-site-agent-litellm/) | LiteLLM (virtual key lifecycle + usage reporting) plugin |
| [moab](plugins/moab/README.md) | [`waldur-site-agent-moab`](https://pypi.org/project/waldur-site-agent-moab/) | MOAB plugin |
| [mup](plugins/mup/README.md) | [`waldur-site-agent-mup`](https://pypi.org/project/waldur-site-agent-mup/) | MUP plugin |
| [nextcloud](plugins/nextcloud/README.md) | [`waldur-site-agent-nextcloud`](https://pypi.org/project/waldur-site-agent-nextcloud/) | Nextcloud plugin |
| [okd](plugins/okd/README.md) | [`waldur-site-agent-okd`](https://pypi.org/project/waldur-site-agent-okd/) | OKD/OpenShift plugin |
| [opennebula](plugins/opennebula/README.md) | [`waldur-site-agent-opennebula`](https://pypi.org/project/waldur-site-agent-opennebula/) | OpenNebula VDC plugin |
| [rancher](plugins/rancher/README.md) | [`waldur-site-agent-rancher`](https://pypi.org/project/waldur-site-agent-rancher/) | Rancher plugin |
| [rancher-kc-crd](plugins/rancher-kc-crd/README.md) | [`waldur-site-agent-rancher-kc-crd`](https://pypi.org/project/waldur-site-agent-rancher-kc-crd/) | Rancher + Keycloak CRD-driven plugin |
| [slurm](plugins/slurm/README.md) | [`waldur-site-agent-slurm`](https://pypi.org/project/waldur-site-agent-slurm/) | SLURM plugin |
| [waldur](plugins/waldur/README.md) | [`waldur-site-agent-waldur`](https://pypi.org/project/waldur-site-agent-waldur/) | Waldur-to-Waldur federation plugin |
<!-- END PLUGIN TABLE -->

## License

MIT License - see [LICENCE](./LICENCE.md) file for details.
