# Reliability and Recovery

No single message has to arrive for work to get done. The agent and Waldur both repair what was
missed, so most failures heal on their own. This page lists what recovers by itself and how fast,
what needs a person, and what to watch. The linked pages have the details.

## What recovers by itself

Polling agents (`order_process`, `membership_sync`, `report`) read the current state from Waldur
on every cycle (every 5 minutes for orders and memberships, every 30 for usage), so a missed cycle
is made up by the next one. Event-mode agents (`event_process`) act on messages, and missed
messages are made up by the following:

<!-- pyml disable-num-lines 14 line-length -->
| What went wrong | What repairs it | Within |
|---|---|---|
| Connection to the broker dropped, a RabbitMQ node restarted | The agent reconnects with a growing backoff; after 10 failed attempts its watchdog retries once a minute | Seconds, at most about 2 minutes after the broker is back |
| The agent's queue was deleted, or its RabbitMQ user replaced | The agent registers the queue again; Waldur creates the queue and the user | Seconds |
| A message was lost or expired (more than an hour in the queue) | The agent's reconciliation pass: orders stuck for 30 minutes, API key commands, offering users, project accounts | 60 minutes |
| A pause or downscale message was lost | The agent applies every resource's paused/downscaled status again | 60 minutes |
| The agent never acted on an order | Waldur sends again pending-provider orders older than an hour, and executing orders unchanged for an hour (up to 7 days after creation) | 1 hour |
| The agent never confirmed a resource | Waldur asks the agent about resources not synced for an hour, 50 per offering per run, each at most once an hour | 10 minutes per run |
| An API key's limit pause failed at the backend | Waldur sends the pause again | 5 minutes |
| An offering user account is missing | Waldur creates it | 3 hours |
| SLURM periodic usage limits drifted | Waldur sends the current settings again | 10 minutes |
| The agent is stuck: a queue down for 15 minutes, or a handler running for 30 | The agent stops its liveness heartbeat, and the probe makes the orchestrator restart it | About 20 minutes |

Handlers are idempotent: they re-read the order or resource from Waldur, so a message handled
twice does no harm. A handler that fails is logged and its message dropped; the next
reconciliation tries the work again.

## What needs a person

- **A configuration change in Waldur.** An agent with `configuration_source: waldur` keeps the
  configuration it loaded at start. Every 10 minutes it compares it with what Waldur serves, and
  logs `restart needed` with the names of what changed. Restart its services.
- **A refused registration or an unreachable federation target.** A restart would not fix these,
  so they never fail liveness. They are logged at ERROR and retried; fix the cause they name.
- **A retired or replaced agent host.** Its identity keeps the offering marked **Outdated**.
  Remove it under **Administration → Site agents**.
- **A broker outage longer than an hour.** Queued messages expire. The reconciliation above
  catches up, but only at its own pace.

## What to watch

- **Liveness**: each service writes its own heartbeat file, and
  `waldur_site_healthz --liveness-only` fails when it is more than 5 minutes old. See
  [Heartbeat file per service](deployment.md#heartbeat-file-per-service).
- **Waldur, for staff and support**: **Administration → Site agents**.
  - **Resource delivery**: pauses and downscales not applied, resources never confirmed,
    agents outdated or silent. `waldur check_site_agent_delivery` gives the same checks
    from the command line.
  - **Agent identities**: each agent's version, configuration version and event delivery.
- **Waldur, for the provider**: an offering's integration shows **Disconnected** after an hour
  without a request from its agent, and a daemon service shows **Idle** after 10 minutes
  without a processor run. The `report` service is exempt from both.

The intervals above are defaults. The agent's are set with environment variables; see
[Environment variables](configuration.md#environment-variables).

## Further reading

- [Event Mode: Broker Failures and Recovery](event-mode-broker-failures.md): each broker failure,
  measured recovery times and log messages
- [Plugin Architecture](architecture.md#periodic-reconciliation): reconciliation, message
  handling and the STOMP watchdog in depth
- [Configuration source](configuration.md#configuration_source): configuration served by Waldur
  and the restart-needed check
