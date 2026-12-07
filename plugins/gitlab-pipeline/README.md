# GitLab pipeline plugin for Waldur Site Agent

Provisions Waldur marketplace resources by running GitLab CI/CD pipelines. Each
order runs the pipeline the offering configures for its operation (create,
update, terminate), with pipeline variables rendered from the order. The order
stays `EXECUTING` until the pipeline finishes: success completes it, failure
errs it with the failed jobs named.

Nothing about the pipelines is hardcoded. An offering maps Waldur data to the
variables its pipeline expects in the agent configuration, so a new
pipeline-backed offering needs configuration, not code.

## How an order runs

```mermaid
sequenceDiagram
    participant W as Waldur
    participant A as Site agent
    participant G as GitLab
    W->>A: order (PENDING_PROVIDER)
    A->>A: compute params and backend ID, check rules
    alt a rule fails
        A->>W: reject, with the reason
    else
        A->>W: approve
        A->>G: POST /projects/:id/pipeline (variables)
        A->>G: play the configured manual jobs
        A->>W: order.backend_id = "<operation>:<pipeline id>"
        loop each processing cycle
            A->>G: GET pipeline
        end
        G-->>A: success / failed / canceled
        A->>W: order DONE (results recorded) or ERRED (failed jobs named)
    end
```

- **Create** starts the `create` pipeline. The resource's backend ID comes from
  the `resource_id` template and never changes afterwards.
- **Update** (limits, plan, or options when Waldur makes an order of the
  change) starts the `update` pipeline with the resource *as the order leaves
  it*: new limits, merged options.
- **Terminate** starts the `terminate` pipeline. A resource that never got a
  backend ID is terminated without one; an offering without a `terminate`
  pipeline leaves the infrastructure in place and logs a warning.
- **Pause and downscale** are not supported; the agent reports them as not
  done instead of pretending.
- **Retry.** When Waldur retries an order that erred because its pipeline failed
  or timed out, the agent runs the operation again. A failed order's backend ID
  becomes `failed:<operation>:<pipeline id>` for that reason.

Every pipeline is created through the pipelines API, so `CI_PIPELINE_SOURCE` is
`api`.

### What the token needs

The token needs the `api` scope and a role on the project that GitLab lets:

- **run pipelines on `ref`.** On a protected branch that is the role allowed to
  push or merge to it. Under GitLab's default protection that is Maintainer, so
  a Developer token is refused ("You do not have sufficient permission to run a
  pipeline on 'main'") unless Developers are allowed to merge;
- **set pipeline variables.** The project's *Minimum role to use pipeline
  variables* must include the token's role (new projects default to Developer);
- **read pipeline variables, play manual jobs and download artifacts.** Developer
  or higher.

A trigger job runs its downstream pipeline as the same user, so the token's
user must also be allowed to run pipelines in every downstream project.

## Rules checked before anything runs

When the agent evaluates an order in `PENDING_PROVIDER` it computes everything
the pipeline would get and rejects the order, with the reason shown to the
consumer, when:

- a `required` param is missing, a value has the wrong `type`, does not match its
  `pattern`, or is one of its `reserved` values;
- the backend ID does not match `resource_id_pattern`, or another live resource
  of the offering already has it (the pipeline would act on *that* resource's
  infrastructure). This is checked again just before the create pipeline starts:
  two orders for the same ID can both pass while pending, and the second errs
  there instead. Only resources of this offering are compared: offerings that
  run pipelines in one GitLab project need backend IDs that cannot collide, for
  instance by starting them with a fixed prefix per offering;
- an update lowers an `int` param with `allow_decrease: false`. The value before
  the update is computed from the resource as it was, without the order, so a
  param that must not decrease has to be read from `resource` (`resource.limits`
  and `resource.options` hold the new values in an update). A param read only
  from `order` has no earlier value and is not compared;
- the order is an update and the offering has no `update` pipeline.

The same checks run again when the order executes, for orders Waldur approved
on its own; there a failed check errs the order instead. A terminate order runs
the checks too: a backend ID made `reserved` later is not destroyed. There is no
override for that: when a rule tightened later refuses a resource's stored
values, its terminate order errs on every retry. Relax the rule in the agent
configuration, or remove the infrastructure in GitLab by hand and have staff
finish the resource in Waldur.

## Running pipelines one at a time

`concurrency_key` is a template. While a pipeline started by the agent with the
same key has not finished, a new order for that key waits (it is retried each
cycle). Use it when concurrent pipelines conflict.

A pipeline that GitLab shows as `manual` but that has only unplayed manual jobs
left does not hold the key: its work is done. GitLab keeps such a pipeline at
`manual` for good, so `manual` pipelines older than `pipeline_timeout_minutes`
are not looked at at all, whatever they wait for: their order has erred or
cancelled them by then, and nothing in them runs unless someone plays a job by
hand. Any other pipeline that holds the key for longer than
`pipeline_timeout_minutes` belongs to no order any more (its own order erred at
the timeout), so the waiting order errs instead of waiting for good, naming the
pipeline to finish or cancel before retrying.

Choose the key by what the pipelines share, not by who ordered them. Pipelines
that commit to one repository conflict whoever they are for: with a key per
client, two clients' pipelines still race to push, and one fails. Use a constant
key (`concurrency_key: state-repo`) for that, or have the pipeline retry its
push; keep a per-client key for pipelines that only touch that client's
infrastructure.

The agent also tags each pipeline with `WALDUR_REQUEST` (resource UUID,
operation and order UUID). If an order is retried while its pipeline still
runs, for instance after the agent restarted between starting the pipeline and
recording it, the agent adopts that pipeline instead of starting a second one.
Another order for the same resource never adopts it: its pipeline would carry
the earlier order's values. Only unfinished pipelines are adopted: when the
agent stops after starting a pipeline and before recording it, and the pipeline
finishes before the agent is back, the retried order starts a second one.

Both rely on reading pipeline variables. GitLab shows a Developer only the
variables of pipelines it started itself, so pipelines other users start through
the API are left alone: they hold no key and are never adopted. A token that
cannot read the variables of its own pipelines makes the agent log a warning,
skip adoption, and, when `concurrency_key` is set, wait until no API-started
pipeline runs on `ref`.

## Configuration

```yaml
offerings:
  - name: Team Kubernetes Cluster
    waldur_api_url: https://waldur.example.com/api/
    waldur_api_token: <agent token, OFFERING.MANAGER on the offering>
    waldur_offering_uuid: <offering UUID>
    order_processing_backend: gitlab-pipeline
    backend_type: gitlab-pipeline
    backend_settings:
      gitlab_url: https://gitlab.example.com
      gitlab_token: <project access token>
      project: group/provisioning          # path or numeric ID
      ref: main
      pipeline_timeout_minutes: 240
      resource_id: "{{ params.client_id }}/{{ params.team_name }}"
      params:
        client_id:
          value: "{{ resource.customer_slug }}"
          frozen: true
          required: true
          pattern: "[a-z0-9]([a-z0-9-]*[a-z0-9])?"
        team_name:
          value: "{{ resource.slug }}"
          frozen: true
          required: true
          pattern: "[a-z0-9]([a-z0-9-]*[a-z0-9])?"
          reserved: [shared, global, system]
        worker_count:
          value: "{{ resource.options.worker_count | default(resource.attributes.worker_count) | default(1) }}"
          type: int
          allow_decrease: false
      concurrency_key: state-repo      # every pipeline commits to one repository
      operations:
        create:
          variables:
            ACTION: apply
          play_jobs: [setup]
        terminate:
          variables:
            ACTION: destroy
```

| Setting | Default | Meaning |
|---|---|---|
| `gitlab_url` | — | GitLab base URL |
| `gitlab_token` | — | Token with `api` scope; see [What the token needs](#what-the-token-needs) |
| `gitlab_token_type` | `private` | `private` sends `PRIVATE-TOKEN`; `oauth` sends `Authorization: Bearer` |
| `project` | — | Project path or numeric ID |
| `ref` | `main` | Branch or tag the pipelines run on |
| `verify_tls` | `true` | Verify GitLab's certificate |
| `request_timeout` | `30` | HTTP timeout, seconds |
| `pipeline_timeout_minutes` | `240` | An unfinished pipeline older than this errs the order |
| `cancel_on_timeout` | `false` | Also cancel a timed-out *running* pipeline (one waiting for a manual job always is) |
| `resource_id` | `{{ resource.slug }}` | Template for the backend ID, computed once at creation |
| `resource_id_pattern` | `[A-Za-z0-9][A-Za-z0-9_./-]*` | The backend ID must match it in full |
| `params` | `{}` | Named values, see below |
| `concurrency_key` | unset | Template; one pipeline per key at a time |
| `common_variables` | `{}` | Variables (templates) on every pipeline |
| `context_variable` | `WALDUR_CONTEXT` | Variable holding the whole context as JSON; `null` leaves it out |
| `operations` | — | `create` (required), `update`, `terminate`: `variables` and `play_jobs` |
| `outputs` | unset | Results to read back, see below |

### Params

Params are named values computed from the order, in the order they are
declared; each one can use those before it. Every other template sees them as
`params.<name>`.

| Field | Default | Meaning |
|---|---|---|
| `value` | — | Template |
| `type` | `str` | `str`, `int`, `bool` or `json` |
| `required` | `false` | Reject the order when the value is missing or empty. Otherwise it is `null` |
| `frozen` | `false` | Computed once at creation and stored on the resource; see below |
| `pattern` | unset | Regular expression the value must match in full |
| `reserved` | `[]` | Refused values, compared case-insensitively |
| `allow_decrease` | `true` | For `int`: whether an update may lower it; see the rules above |

A frozen param is stored on the resource as `backend_metadata.frozen_params`
before the create pipeline starts; if it cannot be stored, no pipeline starts.
Updates and termination reuse the stored value, so renaming the resource or its
customer cannot point a pipeline at different infrastructure.

A template that refers to something the order does not have yields a missing
value: use Jinja's `default` filter for fallbacks.

### Naming infrastructure after Waldur's identifiers

Build backend IDs and names from Waldur's own identifiers: `resource.slug`,
`customer_slug`, `project_slug`, `offering_slug` or a UUID, never from
`resource.name`. Waldur makes a resource slug unique across all resources, and
once the create order is executing only staff can change it. Waldur reserves it
for this purpose: a backend account named after the slug. A name can be changed
by anyone who manages the resource, and two teams can share it.

How Waldur generates the slug is set on the offering (`plugin_options`):

| Option | Effect |
|---|---|
| (none) | The name, slugified and cut to **10 characters**, with `-2`, `-3`, … when taken |
| `resource_slug_max_length` | The same, cut to this length instead (at most 40) |
| `resource_slug_template` | A pattern such as `{customer_slug}-{counter_padded}`; see below |

A template can use `{customer_slug}`, `{project_slug}`, `{project_name}`,
`{offering_slug}`, `{year}`, `{month}`, `{counter}` and `{counter_padded}`.

The default 10 characters is usually too short for a name people recognise:
set `resource_slug_max_length: 40` on the offering. Slugs stay unique after a
resource is terminated, so a team re-created under the same name gets a
suffixed slug. Staff can set a slug when ordering, or change it before the order
runs.

Mark such params `frozen` anyway: staff can still change a slug later, and a
customer slug is not locked at all. Give them a `pattern` that starts and ends with a letter or
digit, as in the example: Waldur slugs a name with neither, such as `!!!`, to a
bare suffix like `-8375`.

### Template context

Templates are Jinja2, rendered in a sandbox with undefined values as errors.
Extra filter: `tojson` (no HTML escaping).

| Name | Content |
|---|---|
| `operation` | `create`, `update` or `terminate` |
| `resource` | The Waldur resource as the API returns it (fields below); for an update, as the order leaves it |
| `previous` | For an update, the resource before it; otherwise `null` |
| `order` | The order being checked or run, as the API returns it (see below) |
| `params` | The computed params |
| `resource_id` | The backend ID |
| `outputs` | In `outputs.endpoints` templates only: the published outputs |

Resource fields include `uuid`, `name`, `slug`, `backend_id`, `attributes`,
`limits`, `options`, `plan_uuid`, `plan_name`, `customer_uuid`, `customer_slug`,
`customer_name`, `project_uuid`, `project_slug`, `project_name`, `offering_uuid`,
`offering_slug` and `end_date`. For an update, `limits` are the order's new
limits, `options` the current ones merged with the order's new options, and the
plan the order's plan.

The agent hands create and terminate orders to the plugin without the order, so
for those `order` is read from the resource (`creation_order`,
`order_in_progress`): the same order the checks saw. It is empty when Waldur
does not show the order to the agent's user.

### Variables on every pipeline

Values are passed literally: the agent escapes `$`, so GitLab does not expand
`$NAME` in them. Without it, a resource name such as `${DEPLOY_TOKEN}` would
reach the job as the value of the project's CI variable of that name.

Besides the configured ones, the agent sets:

| Variable | Value |
|---|---|
| `WALDUR_OPERATION` | `create`, `update` or `terminate` |
| `WALDUR_RESOURCE_UUID` | The Waldur resource UUID |
| `WALDUR_RESOURCE_ID` | The backend ID |
| `WALDUR_REQUEST` | `<resource UUID>:<operation>:<order UUID>`, used to adopt a pipeline on retry |
| `WALDUR_CONCURRENCY_KEY` | The concurrency key, when configured |
| `WALDUR_CONTEXT` | The whole context as JSON (name set by `context_variable`), see below |

`WALDUR_CONTEXT` holds `version` (1), `operation`, `resource_id`, `params`,
`resource` (the fields listed above), `previous` (`limits`, `options`,
`plan_uuid`; for an update) and `order_uuid`.

A pipeline written for this plugin can read `WALDUR_CONTEXT` alone and needs no
per-offering variable mapping in the agent.

### Outputs

```yaml
      outputs:
        job: report              # job in the triggered pipeline
        artifact_path: waldur-outputs.json
        format: json             # or dotenv
        endpoints:
          - name: Kubernetes API
            url: "https://{{ outputs.api_vip }}:6443"
```

When a create or update pipeline succeeds, the agent reads the file from the
job's artifacts (`artifacts:paths`, not `artifacts:reports`), stores it as
`backend_metadata.outputs` on the resource, and sets the rendered endpoints.
Endpoint templates see the same context as the pipeline's variables (every
param; for an update, the resource as the order leaves it) plus `outputs`. A
missing or unreadable file is logged; the order still completes. Without
`outputs` the resource records only the last pipeline (`backend_metadata.last_pipeline`).

## Pipeline states

| GitLab status | Order |
|---|---|
| `success` | done |
| `failed`, `canceled`, `skipped` | erred; the message lists the failed jobs and failed downstream pipelines |
| `manual` | decided from the jobs, see below |
| anything else | still running; erred after `pipeline_timeout_minutes` |

GitLab reports `manual` whenever a blocking manual job waits, also when it is
the last job left. The agent then:

- plays the operation's waiting `play_jobs`, and waits;
- waits while any job is still queued or running;
- completes the order when only unplayed manual jobs are left, such as a manual
  `destroy` after `apply`;
- cancels the pipeline and errs the order, naming the manual jobs, when work
  waits behind a manual job the operation does not play.

Only the triggered pipeline's status is read. A trigger job must use
`strategy: depend`, or the pipeline succeeds before its downstream pipeline
has finished.

## When GitLab refuses the pipeline

The order errs with GitLab's reason when the pipeline cannot be created: a `ref`
that does not exist, a token whose role may not run pipelines on it or may not
set variables, or workflow rules that filter the pipeline out. A project GitLab
answers 404 for (missing, or invisible to the token) is treated as unreachable:
the agent skips the offering's orders that cycle and logs a warning, so a
configuration mistake delays orders instead of erring them. Rate limits (429)
and server errors (5xx) are retried on the next cycle too.

If a `play_jobs` job cannot be played right after the pipeline starts, the order
still records the pipeline and the agent tries again when it checks it; when
GitLab refuses to play it then, the agent cancels the pipeline and errs the
order with GitLab's reason.

## What a pipeline should provide

- Run on `CI_PIPELINE_SOURCE == "api"` without a manual gate in front of the
  work, or name the gate in `play_jobs`.
- Use `trigger: strategy: depend` for downstream pipelines.
- Be idempotent for create and update: a retried order runs the same request
  again after a failure, and a pipeline that finished while the agent was down
  is run a second time (see [Running pipelines one at a time](#running-pipelines-one-at-a-time)).
- Fail when the requested change cannot be made, rather than succeeding with a
  warning: success is reported to the consumer as done.
- Optionally, publish results as a JSON or dotenv file in a job's
  `artifacts:paths`.

## Limitations

- The agent has no inventory of what pipelines built: it does not report usage,
  sync memberships or detect drift, and it never recreates missing
  infrastructure.
- Only one GitLab project per offering; operations differ by variables, not by
  project.

## Testing

```bash
cd plugins/gitlab-pipeline && uv run pytest tests/
```
