# Running in Docker

The agent ships as a container image, `opennode/waldur-site-agent`. This page runs it with plain
Docker on a host that can reach both Waldur and the backend. On Kubernetes, use the
[Helm chart](../helm/waldur-site-agent/README.md); to run the agent inside a
[waldur-docker-compose](https://github.com/waldur/waldur-docker-compose) stack, see
[Next to waldur-docker-compose](#next-to-waldur-docker-compose).

## The image

- **Tags.** Every release is tagged with its version (`1.0.7`, `1.0.8-rc.19`). `latest` is the last
  stable release, not the newest build, and can lag the release candidates by months; `yolo` is
  the tip of `main`. Pin a version and upgrade deliberately.
- **Architecture.** The image is built for `linux/amd64` only. On an ARM host it runs only under
  emulation (`--platform linux/amd64`), and much slower.
- **Contents.** Every plugin in the repository at that release, so any `backend_type` works without
  rebuilding. It runs as the user `waldur` (UID 1000) unless started as another UID (see
  [Running as another UID](#running-as-another-uid)), its entrypoint is `waldur_site_agent`, and
  with no arguments it prints the help.
- **No backend tools.** The image has no SLURM command-line tools (`sacctmgr`, `sacct`) and no
  MUNGE. A containerised agent manages SLURM through
  [slurmrestd](../plugins/slurm/README.md#rest-api-execution-mode) (`execution_mode: "rest"`), which needs
  only an HTTP connection to the cluster. Raw-usage resets still need `sacctmgr` and fail with an
  explicit error in a container. CLI mode needs an image of your own with SLURM client tools that
  match the cluster's version and access to its MUNGE socket.
  Backends reached over HTTP, such as Ceph's RGW (see the [Ceph S3 guide](ceph-s3-guide.md)), need
  nothing extra.

## One container per mode

Each container runs one [mode](deployment.md#deployment-overview), exactly as a systemd unit does:

| Combination | Containers |
| ----------- | ---------- |
| Event-based (recommended) | `--mode event_process` and `--mode report` |
| Polling | `--mode order_process`, `--mode membership_sync` and `--mode report` |

Run one `event_process` and one `order_process` container per configuration; two would compete for
the same orders. `report` and `membership_sync` may run more than once.

## Configuration

Write the configuration as for any other deployment (see the [Configuration Reference](configuration.md))
and keep it, with any file it names, in one directory on the host:

```text
/etc/waldur-site-agent/
├── config.yaml          # the agent configuration
└── slurmrestd.token     # a JWT for slurmrestd, if the offering uses REST mode
```

Mount that directory read-only at the same path in the container and pass the configuration with
`--config-file`. Without the flag the agent looks for `waldur-site-agent-config.yaml` in its working
directory, `/app`.

The agent runs as UID 1000, so on Linux the files must be readable by that UID:

```bash
sudo chown -R 1000 /etc/waldur-site-agent
sudo chmod 0600 /etc/waldur-site-agent/*
```

### Running as another UID

The UID is chosen when the container starts, not when the image is built: the image's files are
readable by every user, and the agent writes only its heartbeat, to `/tmp`. To run as an existing
host account, for example one that already owns the configuration files, add `--user` to the
`docker run` commands below and drop the `chown`:

```bash
docker run --user 2000:2000 ...
```

The user needs no entry in the image's `/etc/passwd`. In the Helm chart, set
`securityContext.runAsUser` (and `runAsGroup`) and `podSecurityContext.fsGroup` instead.

Settings that matter in a container:

```yaml
offerings:
  - name: "My SLURM cluster"
    waldur_api_url: "https://waldur.example.com/api/"
    waldur_api_token: "<agent API token>"
    waldur_offering_uuid: "<offering UUID>"
    stomp_enabled: true
    backend_type: "slurm"
    order_processing_backend: "slurm"
    membership_sync_backend: "slurm"
    reporting_backend: "slurm"
    backend_settings:
      default_account: "root"
      customer_prefix: "hpc_"
      project_prefix: "hpc_"
      allocation_prefix: "hpc_"
      # Home directories are made on the cluster, not in the agent's container,
      # which has no mkhomedir_helper: leave this on and every new user logs an error.
      enable_user_homedir_account_creation: false
      execution_mode: "rest"
      cluster_name: "mycluster"
      rest_api:
        url: "http://slurmrestd.example.com:6820"
        api_version: "v0.0.43"          # the data_parser version your slurmrestd serves
        username: "waldur-agent"
        # Re-read on HTTP 401: rewrite the file to rotate the token, no restart needed.
        token_file: "/etc/waldur-site-agent/slurmrestd.token"
    backend_components:
      cpu:
        limit: 10
        measured_unit: "k-Hours"
        unit_factor: 60000
        accounting_type: "usage"
        label: "CPU"
```

`api_version` must be one that the cluster's slurmrestd serves; a wrong one fails with
`HTTP 404` on `/slurm/<version>/ping/`. Variables from
[Environment Variables](configuration.md#environment-variables) are passed with `-e`.

## Check, then run

Check the configuration first. `waldur_site_diagnostics` shows the agent's account and roles, the
offering and its components, and whether the backend answers:

```bash
TAG=<version>   # a release from https://hub.docker.com/r/opennode/waldur-site-agent/tags

docker run --rm \
  -v /etc/waldur-site-agent:/etc/waldur-site-agent:ro \
  --entrypoint waldur_site_diagnostics \
  opennode/waldur-site-agent:$TAG -c /etc/waldur-site-agent/config.yaml
```

Then start the event-based pair. The flags beyond the mount give the containers what the Helm chart
gives its pods: a read-only root filesystem with a writable `/tmp`, where the liveness heartbeat
lives, no Linux capabilities, and no privilege escalation.

```bash
for mode in event_process report; do
  docker run -d --name waldur-site-agent-${mode//_/-} --restart unless-stopped \
    --read-only --tmpfs /tmp --cap-drop ALL --security-opt no-new-privileges:true \
    -v /etc/waldur-site-agent:/etc/waldur-site-agent:ro \
    opennode/waldur-site-agent:$TAG \
    --mode $mode --config-file /etc/waldur-site-agent/config.yaml
done
```

Logs are JSON on standard output:

```bash
docker logs -f waldur-site-agent-event-process
```

The event-process container logs `Started unified STOMP connection for queue …` once it listens
for events. Orders then complete within seconds of being placed; usage is reported every 30
minutes by default (`WALDUR_SITE_AGENT_REPORT_PERIOD_MINUTES`).

## Reaching Waldur

The agent makes REST calls to `waldur_api_url`, and in event mode it also opens a STOMP connection
over a WebSocket. By default the WebSocket goes to the same host, on port 443 at `/rmqws-stomp`,
which is where both the Helm chart and waldur-docker-compose serve it. If Waldur listens on another
port, set `stomp_ws_port` too: it does not follow the port in `waldur_api_url`.

- **Use Waldur's own domain name.** The reverse proxy of a waldur-docker-compose stack refuses a
  TLS handshake for any server name but `WALDUR_DOMAIN`, so an IP address or another alias fails.
  If the agent's host cannot resolve the name, map it with `--add-host waldur.example.com:<ip>`.
- **A certificate from a private CA** must be trusted in the container. `verify_ssl: false` turns
  off verification for the REST calls only; the STOMP WebSocket still verifies, and fails with
  `CERTIFICATE_VERIFY_FAILED`. Give the container a CA bundle that includes your CA and point
  `SSL_CERT_FILE` at it; both the REST client and the WebSocket honour it, and `verify_ssl` can
  stay on:

  ```bash
  docker run --rm --entrypoint cat opennode/waldur-site-agent:$TAG \
    /etc/ssl/certs/ca-certificates.crt > /etc/waldur-site-agent/ca-bundle.crt
  cat my-ca.crt >> /etc/waldur-site-agent/ca-bundle.crt
  # then add to each docker run:
  #   -e SSL_CERT_FILE=/etc/waldur-site-agent/ca-bundle.crt
  ```

  For a waldur-docker-compose stack on `TLS=internal`, the CA is in its Caddy container:
  `docker cp caddy:/data/caddy/pki/authorities/local/root.crt my-ca.crt`.
- **A proxy** is set with `global_proxy` in the configuration, which the REST calls and the STOMP
  WebSocket both use. The WebSocket cannot use an `https://` proxy URL; with one, or without
  `global_proxy`, pass the proxy as `-e https_proxy=…`.

## Health checks

`waldur_site_healthz --liveness-only` reports whether the agent's main loop touched its heartbeat
file recently; in event mode it also fails once a STOMP connection stays down past
`WALDUR_SITE_AGENT_STOMP_UNHEALTHY_AFTER_MINUTES`. Images from 1.0.8 use it as their Docker
`HEALTHCHECK`, so `docker ps` shows `healthy`.

Images up to 1.0.7 check health with `waldur_site_diagnostics` instead, which reads the
configuration from the default path and calls Waldur within a 3-second timeout; those containers
show `unhealthy` however well the agent runs. Override the check on them:

```bash
--health-cmd "waldur_site_healthz --liveness-only" --health-interval 60s --health-timeout 30s
```

`waldur_site_healthz --config-file /etc/waldur-site-agent/config.yaml` (without
`--liveness-only`) also checks, after the heartbeat, that Waldur answers an authenticated call made
with an offering's credentials (the first one that works).

## Upgrading

Read the [Upgrading Guide](upgrading.md) for the release, then replace the containers:

```bash
TAG=<new version>
docker pull opennode/waldur-site-agent:$TAG
docker rm -f waldur-site-agent-event-process waldur-site-agent-report
# and run them again as above
```

The agent keeps no state outside Waldur and the backend, so nothing needs to be carried over.

## Next to waldur-docker-compose

A waldur-docker-compose stack has an optional `site-agent` profile that runs the event-based pair as
two services on the stack's network, reading `config/waldur-site-agent/config.yaml`. There the agent
reaches the API at `http://waldur-mastermind-api:8080/api/` and the broker directly, without going
through Caddy or its certificate:

```yaml
    waldur_api_url: "http://waldur-mastermind-api:8080/api/"
    stomp_enabled: true
    websocket_use_tls: false
    stomp_ws_host: "waldur-queue"
    stomp_ws_port: 15674
    stomp_ws_path: "/ws"
```

Its README describes the setup under "Waldur Site Agent". An agent on another host connects to the
stack's public URL, as described in [Reaching Waldur](#reaching-waldur).

## Troubleshooting

<!-- pyml disable-num-lines 10 line-length -->
| Symptom | Cause |
| ------- | ----- |
| The container prints the help and exits | No `--mode`/`--config-file` arguments after the image name. |
| `FileNotFoundError` or `PermissionError` on the configuration file | The file is not at the `--config-file` path inside the container, or UID 1000 cannot read it. |
| STOMP: `CERTIFICATE_VERIFY_FAILED` | Waldur's certificate is from a CA the image does not trust; see [Reaching Waldur](#reaching-waldur). |
| `[SSL: TLSV1_ALERT_INTERNAL_ERROR] tlsv1 alert internal error` | The agent calls Waldur by a name other than its domain (an IP address, `host.docker.internal`). |
| `slurmrestd error (GET /slurm/v0.0.43/ping/): HTTP 404` | `rest_api.api_version` is not one the cluster's slurmrestd serves. |
| `The resource … is missing in backend` while the account exists | Read the traceback logged just before it: `Cannot read slurmrestd token file …` means the file is missing or UID 1000 cannot read it; `No slurmrestd token available` means it is empty, or the `token_env` variable is unset. |
| `Unable to create user homedir … mkhomedir_helper` | Set `enable_user_homedir_account_creation: false`. |
| `docker ps` shows `unhealthy` on 1.0.7 or earlier | See [Health checks](#health-checks). |
