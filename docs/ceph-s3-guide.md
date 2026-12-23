# Selling Ceph S3 storage through Waldur

This guide connects a Ceph cluster's object gateway (RGW) to Waldur, from an empty offering to a
consumer uploading their first object. It runs the agent in Docker and keeps the agent's
configuration in Waldur. The [plugin README](../plugins/ceph-s3/README.md) is the reference for every
setting and behaviour mentioned here.

What a consumer gets for each order:

- an RGW **tenant** of their own with one S3 user in it, or, in account mode, an **RGW account**
  whose IAM they run themselves;
- **two S3 access keys** by default (`api_keys_per_resource`), revealed and rotated on the resource's API keys tab in Waldur;
- a **storage ceiling** they choose when ordering, applied as RGW quotas, which they can raise or
  lower later;
- billing for **storage in GB-days**, and optionally **data in, data out and requests**.

The agent talks to RGW only over its Admin Ops HTTP API, so it needs no Ceph packages, keyring or
access to the cluster network. It needs only HTTPS to the gateway and to Waldur.

## Before you start

- A Ceph cluster with RGW, and a shell where `radosgw-admin` works for the one-time setup below.
  Account mode needs Ceph 20.2.2 or later on every gateway.
- A Waldur where you are a staff user or an owner of the service provider organization.
- A host with Docker that reaches both the gateway and Waldur over HTTPS. Running the agent itself
  is covered in [Running in Docker](docker.md).

## 1. Prepare the cluster

1. **Create the agent's RGW user** with admin caps. It needs no `metadata` cap and must not be a
   `--system` user:

   ```bash
   radosgw-admin user create --uid=waldur-agent --display-name="Waldur site agent"
   radosgw-admin caps add --uid=waldur-agent --caps="users=*;buckets=*;usage=read;accounts=*"
   radosgw-admin user info --uid=waldur-agent    # keys[0].access_key and keys[0].secret_key
   ```

   `usage=read` is needed for traffic and request billing, `accounts=*` for account mode.

2. **Turn on the usage log** if you bill data in, data out or requests, then restart the gateways.
   Ceph ships with it off, and storage billing does not need it:

   ```bash
   ceph config set client.rgw rgw_enable_usage_log true
   ```

3. **Check that the agent's host reaches Admin Ops.** RGW serves it under `/admin` on the S3
   address. Run this from the agent's host, against the name consumers will use:

   ```bash
   curl -s https://s3.example.com/admin/user
   ```

   - `{"Code":"AccessDenied", ...}`: RGW answered, so the agent can reach it.
   - `NoSuchBucket` naming your host: RGW took the host name for a bucket, because it is not the
     gateway's `rgw_dns_name`. Use that name, or add yours to the zonegroup's `hostnames`.
   - An HTML page, a 404 or a timeout comes from something in between, such as a load balancer
     that blocks `/admin`.

## 2. Create the offering in Waldur

In the service provider organization, create an offering of type **Waldur site agent** in a
storage category, then open its **Edit** page.

1. **Accounting → Accounting components.** Add a component per billed quantity. The **type** of
   each is what the agent configuration names in step 4; keep these:

   | Type | Billing | Measured unit | What it bills |
   | ---- | ------- | ------------- | ------------- |
   | `s3_storage` | Usage | GB-day | stored data over time |
   | `s3_egress` | Usage | GB | data served to clients |
   | `s3_ingress` | Usage | GB | data written by clients |
   | `s3_requests` | Usage | 1000 requests | operations |

   Leave out the ones you do not bill. Storage is billed per GB-day: 100 GB kept for a 30-day month
   is 3000 GB-days, so price it as a daily rate.

2. **Accounting → Accounting plans.** Add a plan and price its components.

3. **User input.** Add the ceiling consumers choose when ordering:

   - `max_storage_limit`: integer, label "Storage limit (GB)", required, a default such as 100;
   - `max_object_limit`: integer, label "Object count limit", optional; 0 means no limit.

   An order without `max_storage_limit` gets no quota, and so has no bound on its invoice.

4. **Resource options.** Add the same two fields, so a consumer can change the ceiling on an
   existing resource.

5. **Integration → Operations.** Turn on **Create orders on resource option change**. Without it,
   Waldur records a changed ceiling but never sends it to the agent, and RGW keeps the old quota.

6. **The agent's account.** Create a dedicated Waldur user for the agent, give it the
   **OFFERING.MANAGER** role on this offering (the offering's **Team**), and create an API token
   for it with an indefinite lifetime. [Quickstart](quickstart.md#1-create-the-offering-in-waldur)
   step 1 walks through it.

7. **Activate** the offering, and copy its UUID from **Integration → Credentials**.

Leave **Manage API keys one by one** (Integration → Resource display options) off. Revealing and
rotating keys works without it, and the per-key governance it adds is not supported by this plugin.

## 3. Choose user mode or account mode

<!-- pyml disable-num-lines 6 line-length -->
| | User mode (default) | Account mode (`rgw_accounts: true`) |
| - | ------------------- | ----------------------------------- |
| Each resource is | a tenant with one S3 user, `root` | a tenant with an RGW account, root user `root` |
| The consumer can | use the keys Waldur gives them (two by default) | also create IAM users, keys, groups and policies in the account |
| The ceiling applies to | the user, and to each bucket | the account (including its IAM users' buckets), and to each bucket |
| Ceph version | any | 20.2.2 or later |

The choice applies to new resources: resources created before a switch stay as they are.

## 4. Put the agent configuration into Waldur

With the configuration in Waldur, the file on the agent's host holds only how to reach Waldur and
the RGW admin keys. Everything else is edited in Waldur, and an agent restart applies it (see
[`configuration_source`](configuration.md#configuration_source)).

Write this block to a file, with your offering UUID and gateway address. The import ignores
`waldur_api_url` and `waldur_offering_uuid`, which stay in the agent's own file (step 5); with them
the block is also a complete configuration you could run as is, without Waldur holding it:

```yaml
offerings:
  - name: "Ceph S3"
    waldur_api_url: "https://waldur.example.com/api/"
    waldur_offering_uuid: "<offering UUID>"
    backend_type: "ceph_s3"
    order_processing_backend: "ceph_s3"
    membership_sync_backend: "ceph_s3"
    reporting_backend: "rgw_usage"
    stomp_enabled: true
    backend_settings:
      s3_endpoint: "https://s3.example.com"   # what consumers connect to, and where Admin Ops is
      rgw_accounts: false                     # true for account mode
    backend_components:
      s3_storage:
        accounting_type: "usage"
        backend_name: "storage"
        label: "Storage"
        measured_unit: "GB-day"
        unit_factor: 1000000000               # bytes per GB, decimal
      s3_egress:
        accounting_type: "usage"
        backend_name: "bytes_sent"
        label: "Data out"
        measured_unit: "GB"
        unit_factor: 1000000000
      s3_ingress:
        accounting_type: "usage"
        backend_name: "bytes_received"
        label: "Data in"
        measured_unit: "GB"
        unit_factor: 1000000000
      s3_requests:
        accounting_type: "usage"
        backend_name: "ops"
        label: "Requests"
        measured_unit: "1000 requests"
        unit_factor: 1000
```

On the offering's **Edit** page, open **Integration → Agent configuration**, choose **Import
configuration** and paste it. The preview lists what changes. It also lists the components whose
unit factor differs from Waldur's: apply those as well, since a unit factor of 1 would set a 5 GB
ceiling as 5 bytes, and bill bytes as gigabytes. Waldur does not store the RGW admin keys; it
lists them as secrets the agent keeps.

Leave the component keys out if you did not create those components in step 2.

## 5. Write the agent's file

On the agent's host, in `/etc/waldur-site-agent/config.yaml`:

<!-- The docs check's stand-in Waldur serves a SLURM offering, which refuses Ceph's secret keys;
this block was run against a Waldur serving the Ceph offering. -->
<!-- docs-check: skip -->

```yaml
timezone: "UTC"                     # the timezone Waldur bills in
offerings:
  - name: "Ceph S3"
    configuration_source: waldur
    waldur_api_url: "https://waldur.example.com/api/"
    waldur_api_token: "<the agent account's token>"
    waldur_offering_uuid: "<offering UUID>"
    backend_settings:
      admin_access_key: "<waldur-agent access key>"
      admin_secret_key: "<waldur-agent secret key>"
```

Besides these, the block may hold only `verify_ssl`, the OIDC client settings in place of the token,
and secret `backend_settings`. Any other key is refused at start, so nothing configured here can
silently differ from Waldur. One file may hold several offerings, Ceph and others, each with its own block.

Make it readable by the agent's user, UID 1000 unless you choose another in step 6, and by nobody else:

```bash
sudo chown -R 1000 /etc/waldur-site-agent
sudo chmod 0600 /etc/waldur-site-agent/config.yaml
```

## 6. Run the agent

Check the configuration first:

```bash
TAG=<version>   # a release from https://hub.docker.com/r/opennode/waldur-site-agent/tags
docker run --rm -v /etc/waldur-site-agent:/etc/waldur-site-agent:ro \
  --entrypoint waldur_site_diagnostics \
  opennode/waldur-site-agent:$TAG -c /etc/waldur-site-agent/config.yaml
```

Look for these lines in its output:

```text
Offering Ceph S3 (<uuid>): configuration source waldur, version …
Role name: OFFERING.MANAGER
Scope name: Ceph S3
Using ceph_s3 backend (distro waldur-site-agent-ceph-s3, version …) for Ceph S3 offering
Admin Ops URL: https://s3.example.com/admin
=== Diagnostics completed successfully ===
```

Then start the event-based pair: one container takes orders over STOMP, the other reports usage.
Put this in `/opt/waldur-site-agent/compose.yaml`:

```yaml
x-agent: &agent
  image: opennode/waldur-site-agent:${TAG:?set TAG to the agent release}
  user: "${AGENT_UID:-1000}:${AGENT_GID:-1000}"   # the image's own user unless .env says otherwise
  restart: unless-stopped
  volumes:
    - /etc/waldur-site-agent:/etc/waldur-site-agent:ro
  # As the Helm chart's pods: nothing writable but /tmp, where the liveness
  # heartbeat lives, no capabilities, no privilege escalation.
  read_only: true
  tmpfs:
    - /tmp
  cap_drop:
    - ALL
  security_opt:
    - no-new-privileges:true

services:
  event-process:          # exactly one per configuration: two would compete for orders
    <<: *agent
    container_name: waldur-site-agent-event-process
    command: ["--mode", "event_process", "--config-file", "/etc/waldur-site-agent/config.yaml"]
  report:
    <<: *agent
    container_name: waldur-site-agent-report
    command: ["--mode", "report", "--config-file", "/etc/waldur-site-agent/config.yaml"]
```

Start it, with the release you checked above:

```bash
cd /opt/waldur-site-agent
echo "TAG=$TAG" > .env           # compose reads TAG from here on every later command
docker compose up -d
docker compose ps                # both services up, and healthy on images from 1.0.8
```

To run the agent as another user, for instance one whose UID your host's policy reserves for
services, set it in `.env` and give that UID the configuration:

```bash
cat >> .env <<'END'
AGENT_UID=2001
AGENT_GID=2001
END
sudo chown -R 2001:2001 /etc/waldur-site-agent
docker compose up -d             # recreates both containers as 2001:2001
docker compose exec report id    # uid=2001 gid=2001
```

Any UID works: the image's files are readable by everyone, and the agent writes only to `/tmp`.
The user needs no entry in the image's `/etc/passwd`.

The same containers can be started with plain `docker run`, one per mode; see
[Running in Docker](docker.md#check-then-run).

`docker logs waldur-site-agent-event-process` shows `Started unified STOMP connection` once the
agent listens for orders. In a waldur-docker-compose stack, the `site-agent` profile runs the same
pair; see [Next to waldur-docker-compose](docker.md#next-to-waldur-docker-compose).

## 7. Check it with a first order

1. **Order** a resource of the offering as any project member, with a storage limit. The order
   moves to **Done** within seconds.
2. **On the resource page**, the access endpoint is the S3 address, and the metadata shows
   `s3_user` and `s3_tenant` (and `s3_account_id` in account mode). On the cluster:

   ```bash
   radosgw-admin user info --uid='<s3_tenant>$root'   # user_quota.max_size = the ordered GB × 10^9
   ```

3. **Reveal a key** on the resource's API keys tab, and use it:

   ```bash
   export AWS_ACCESS_KEY_ID=<access key> AWS_SECRET_ACCESS_KEY=<secret key>
   export AWS_DEFAULT_REGION=default        # s3_region, which is the zonegroup's api_name
   aws --endpoint-url https://s3.example.com s3 mb s3://results
   aws --endpoint-url https://s3.example.com s3 cp ./data.bin s3://results/
   ```

   In account mode, the same key also manages the account's IAM:
   `aws --endpoint-url https://s3.example.com iam create-user --user-name reader`.

4. **Usage** appears on the resource after the next report pass, every 30 minutes by default
   (`docker compose restart report` runs one at once). Storage shows a running GB-day total with
   the level it was accrued at; data in, data out and requests show the month's totals.

## Day to day

- **Changing the ceiling.** A consumer edits the storage limit in the resource's options. Waldur
  creates an update order, and the agent sets the new user and bucket quotas (in account mode,
  the account's). RGW checks quotas against statistics it syncs periodically, so a tenant can
  write somewhat past its ceiling before writes are refused.
- **Termination needs empty buckets.** Terminating a resource that still owns buckets fails the
  order with an error that it "still owns" buckets ("Empty and remove them first"), and leaves
  the data and the resource as they were. Once the consumer has removed the buckets, terminate again. In account
  mode the agent then removes the IAM users, roles and groups the consumer created, and the account.
- **Keys.** Rotating a key on the API keys tab replaces it at RGW before Waldur shows the new one;
  the resource's other key, if it has one, keeps working throughout. IAM users and keys a consumer created in
  account mode are theirs, and a rotation does not touch them.
- **Configuration changes** are made in Waldur, under **Integration → Agent configuration**, and
  apply when the agent restarts: `docker compose restart` in `/opt/waldur-site-agent`.
- **Trimming the usage log.** The agent never trims it. On a large cluster, trim each month once
  its invoices are final; see the plugin README's
  [usage reporting](../plugins/ceph-s3/README.md#reporting-from-rgw-itself-rgw_usage).

## Troubleshooting

<!-- pyml disable-num-lines 12 line-length -->
| Symptom | Cause and fix |
| ------- | ------------- |
| The agent stops at start: `Waldur answered HTTP 403 … for its configuration` | The token's account lacks OFFERING.MANAGER on the offering. |
| The agent stops at start: `… takes its configuration from Waldur … Set these in Waldur instead: …` | The file's block holds more than connection details and the two admin keys. Remove the keys it names; they belong in Waldur's agent configuration. |
| Warnings `backend_type is 'ceph_s3' in the local configuration but 'slurm' in Waldur` | The offering has no agent configuration in Waldur, and the file still configures it locally. Import it as in step 4. |
| Order erred, Admin Ops answers `NoSuchBucket` | The agent uses a host name that is not the gateway's `rgw_dns_name`; see step 1. |
| Order erred: `AccessDenied` or `403` from `/admin/…` | The agent's RGW user lacks a cap; check `radosgw-admin user info --uid=waldur-agent`. |
| The ordered ceiling shows as a few bytes in `radosgw-admin user info` | A component's `unit_factor` is 1 in Waldur; apply the unit factors when importing (step 4). |
| Data in, data out and requests stay at zero | The usage log is off (step 1); the agent also logs a warning naming `rgw_enable_usage_log`. |
| Account mode orders fail naming the Ceph version | A gateway runs a release before 20.2.2. |
| Termination erred: "… still owns … Empty and remove them first" | Expected: empty and remove the buckets, then terminate again. |

## Try it locally

[`examples/ceph-local/bootstrap.sh`](../examples/ceph-local/bootstrap.sh) starts a throwaway
single-node Ceph (one mon, mgr and file-backed OSD, and RGW on port 8000) in one container of the
official image, enough to follow this guide end to end:

```bash
docker run -d --name ceph --hostname ceph -p 8000:8000 \
  -v "$PWD/examples/ceph-local/bootstrap.sh:/bootstrap.sh:ro" \
  --entrypoint /bootstrap.sh quay.io/ceph/ceph:v20.2.5
docker logs -f ceph                    # until "CEPH READY"
docker exec ceph radosgw-admin user create --uid=waldur-agent --display-name="Waldur site agent"
docker exec ceph radosgw-admin caps add --uid=waldur-agent \
  --caps="users=*;buckets=*;usage=read;accounts=*"
```

Its gateway answers to the name `ceph` (`RGW_DNS_NAME` changes it), so put the agent and your S3
client on the same Docker network as the container (`--network`) and use
`s3_endpoint: "http://ceph:8000"`. To use it beside a waldur-docker-compose stack, start it with
`--network <stack>_default`.
