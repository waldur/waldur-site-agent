# Event Mode: Broker Failures and Recovery

How an agent in event mode (`waldur_site_agent -m event_process`) reacts when RabbitMQ, the proxy
in front of it, or the agent's queue fails: what it does on its own, how long recovery takes, what
it writes to the log, and when the liveness check fails so that a restart takes over.

The behaviour and timings below were measured against RabbitMQ 4.4.1 (and 3.13 for the error
texts) in a three-node cluster behind a load balancer, with Waldur Mastermind registering the
queues. Those measurements were taken while Waldur still created classic queues; what changed with
the move to quorum queues is described where it applies.

## How event mode is wired

- For each offering with `stomp_enabled: true`, the agent registers a queue through the Waldur API
  (`POST /api/marketplace-site-agent-identities/{uuid}/register_queue/`; doing it again is
  "re-registration" below) and subscribes to it over STOMP on a WebSocket
  (`stomp_ws_host`, default path `/rmqws-stomp`).
- Waldur answers with the queue and a RabbitMQ user for the agent. The agent logs in as that user
  with its Waldur API token as the password.
- Waldur creates a **quorum** queue with:

  | Argument | Value | Consequence |
  |---|---|---|
  | `x-queue-type` | `quorum` | The queue is replicated across the cluster's nodes |
  | `x-message-ttl` | 1 hour | A message nobody consumes within an hour expires |
  | `x-max-length` | 10 000 | Beyond that, new messages are refused |
  | `x-overflow` | `reject-publish` | Refused messages are discarded |
  | `x-dead-letter-routing-key` | `waldur.dlq.messages` | Expired messages are dead-lettered under this name |

  Waldur does not declare a `waldur.dlq.messages` queue, and each agent's queue lives in a vhost of its own,
  so dead-lettered messages are **discarded** unless you declare a queue of that name in the agent's vhost.
  The periodic reconciliation catches up on what they carried.

  RabbitMQ also gives a quorum queue a delivery limit (20 by default in RabbitMQ 4): a message that
  is delivered and not acknowledged that many times, because its handler keeps crashing the agent
  for example, is dropped.

  A quorum queue has a replica on several nodes and keeps working while a majority of them is up.
  Before, Waldur created classic queues, which live on **one** node: the one that served Waldur's
  management API call when the queue was created.
- Waldur replaces a queue created with other arguments, such as a classic queue from before the
  move, when the agent registers it again or when an operator runs
  `waldur migrate_subscription_queues`. See [Waldur replaces the queue](#waldur-replaces-the-queue).
- Messages are acknowledged after their handler returns, one at a time. A message that was being
  handled when its connection or subscription went away is delivered again later, so a handler can
  see the same event twice.
- Every offering's queue has its own connection; one failing does not affect the others.

## What happens when something fails

<!-- pyml disable-num-lines 10 line-length -->
| Failure | What the agent does | Typical recovery | Liveness |
|---|---|---|---|
| Network drop, proxy restart, restart of the RabbitMQ node the agent is connected to | Reconnects at once; through a load balancer it lands on another node | Seconds | Unaffected |
| The node that holds the agent's queue stops (rolling restart, crash, SIGKILL) | Subscribes again; while the node is down, reconnects with a growing backoff | Within the current backoff once the node is back: seconds after a short outage, up to 2 minutes after a long one | Withheld only if it lasts longer than `STOMP_UNHEALTHY_AFTER_MINUTES` |
| The node that holds the agent's queue hangs (frozen, cut off by a network partition) | Nothing arrives and no error either; the connection times out and the agent reconnects about every 30 seconds | Seconds after the node answers again | Withheld only if it lasts longer than `STOMP_UNHEALTHY_AFTER_MINUTES` |
| The whole broker or the proxy is unreachable | Retries the connection with a growing backoff (up to 2 minutes); after 10 failed attempts the listener stops and the watchdog retries once a minute | Within the current backoff, at most about 2 minutes | Withheld after `STOMP_UNHEALTHY_AFTER_MINUTES` |
| The broker refuses the agent's login (its RabbitMQ user was deleted or replaced) | Re-registers the queue and logs in as the RabbitMQ user Waldur returns | Seconds | Unaffected |
| The agent's queue is deleted | Asks Waldur to register the queue again; Waldur creates it again | Within the current backoff; agents older than 1.0.8-rc.7 within about 6 minutes: see [below](#the-agents-queue-is-deleted) | Unaffected unless Waldur cannot create the queue |
| Waldur replaces the queue (classic to quorum) | Subscribes again to the new queue | Seconds: see [below](#waldur-replaces-the-queue) | Unaffected |
| A message handler hangs | Later messages on that queue wait; the connection stays up | Needs the handler to return or a restart | Withheld after `STOMP_HANDLER_STUCK_AFTER_MINUTES` plus `STOMP_UNHEALTHY_AFTER_MINUTES` |

Messages published while the agent is not consuming wait in the queue, as long as the queue's node
is up. Nothing is lost by the agent being away, unless it stays away for more than an hour (TTL)
or more than 10 000 messages pile up. Messages Waldur tries to publish while the queue's node is
down are not stored anywhere. They are made up by the agent's periodic reconciliation
(`RECONCILIATION_PERIOD_MINUTES`, default 60) and by Waldur, which sends again the orders and
resources an agent has not acted on; see [Reliability and Recovery](reliability.md).

### The queue's node goes down

This is the case that used to leave agents connected but silent until someone restarted them.
It was measured with classic queues, where stopping the one node that held the queue made the
queue unavailable. A quorum queue stays available while a majority of its replicas is up, so the
sequence below applies when that majority is lost.

RabbitMQ cancels the agent's subscription when the node that holds its queue stops, but keeps the
agent's own connection open. The agent receives:

```text
Received an error Server cancelled subscription ... on queue consumer_<id>
Broker cancelled the subscription to queue consumer_<id>; subscribing again
```

It subscribes again at once on the same connection. While the node is still down, RabbitMQ answers
with `not_found` and closes the connection:

```text
Received an error not_found queue 'consumer_<id>' in vhost '<vhost>' process is stopped by supervisor ...
Queue consumer_<id> exists but its node is unavailable; waiting for it instead of registering the queue again
```

The queue still exists, so the agent does not ask Waldur to register it again. It reconnects, and
each connection the broker closes right after CONNECTED makes the next attempt wait longer:

```text
Connection of queue consumer_<id> closed 0.0s after CONNECTED, reconnecting in 2.1s
```

The waits are roughly 1, 2, 4, 8, 16, 32, 64, then 120 seconds (with jitter), so a node that is
down for minutes costs one short-lived connection per 2 minutes per offering, and no Waldur API
calls. Once the node is back, the next attempt subscribes and the messages that waited in the
queue are delivered.

Measured with the queue's node stopped for 7 minutes: no Waldur API calls during the outage, the liveness
heartbeat withheld once the threshold passed, and the message that waited in the queue delivered 113
seconds after the node was back (the agent was at the 2-minute end of its backoff). Twenty consumers whose
queues shared the stopped node all recovered without a single re-registration.

### The agent's RabbitMQ user is replaced

Waldur's queue registration can replace the agent's RabbitMQ user with a new one, deleting the old
one: it does so whenever it cannot confirm the old user through the RabbitMQ management API, and a
management API error (a 502 from a proxy in front of a stopped node, for example) counts as that.
The agent then gets:

```text
Received an error Bad CONNECT Access refused for user '<old user>' on queue consumer_<id>
Registering queue consumer_<id> again: the broker refused the login
Queue consumer_<id> was registered again with a new RabbitMQ user; connecting as it from now on
```

and its next connection attempt logs in as the new user. Measured: connected again 2 to 4 seconds
after the user was deleted. Older agents keep retrying the deleted user until they are restarted.

### The agent's queue is deleted

When the queue is deleted on its own (by hand or by a script; a broker reset that also loses the users
recovers by itself, as above), RabbitMQ cancels the subscription and answers every new one with `not_found …
no queue …`. The agent asks Waldur to register the queue again, and Waldur creates the queue with the
current arguments as part of that registration. The agent subscribes on its next attempt, within its
current backoff. If Waldur cannot create the queue, the registration fails with a 503 and the agent
keeps retrying it.

Agents older than 1.0.8-rc.7 do not register again: they log the cancellation and stay connected
without a subscription. For them, Waldur runs a check every 5 minutes
(`restore_event_consumer_queues`). It creates registered queues that are missing, and closes the
connections of an agent whose queue has no consumer, once the connection is more than a minute old.
The older agent reconnects on its own and subscribes to the queue again, so it recovers within
about 6 minutes. This check is temporary and will be removed once such agents are no longer in use.

With a Waldur older than the move to quorum queues, registration does not create a missing queue.
There, delete the agent's RabbitMQ user (`rabbitmqctl delete_user <user>`): its next login is
refused, it registers again, and Waldur creates both a new user and the queue.

### Waldur replaces the queue

A queue's type cannot be changed in place, so Waldur deletes a queue created with other arguments
(a classic queue, for example) and creates it again as a quorum queue. It does so when the agent
registers the queue again and when an operator runs `waldur migrate_subscription_queues`; messages
waiting in the old queue are lost, and the periodic reconciliation catches up on them.

RabbitMQ cancels the agent's subscription when the old queue is deleted. A 1.0.8 agent subscribes
again on the same connection. After the new queue exists, Waldur also closes the connections that
were consuming from the old one, so agents older than 1.0.8-rc.7, which do not subscribe again by
themselves, reconnect and subscribe to the new queue. An older agent that subscribed only a few
seconds before the replacement may not be listed as a consumer yet and is not disconnected; the
5-minute check above recovers it.

### Liveness and restarts

The event-mode agent touches its heartbeat file (`WALDUR_SITE_AGENT_HEARTBEAT_PATH`) once a minute
while all its consumers are healthy. It stops touching it when a consumer has been down for longer
than `WALDUR_SITE_AGENT_STOMP_UNHEALTHY_AFTER_MINUTES` (default 15). `waldur_site_healthz
--liveness-only` fails once the heartbeat is older than `--max-age` (300 seconds), so a liveness
probe built on it restarts the agent about 20 minutes into an outage it cannot recover from by
itself. See [Heartbeat file per service](deployment.md#heartbeat-file-per-service).

"Down" here means: not connected, connected without a subscription, or a handler running past
`WALDUR_SITE_AGENT_STOMP_HANDLER_STUCK_AFTER_MINUTES` (default 30). A consumer counts as recovered
only after staying connected for two watchdog ticks, so one that the broker keeps closing right
after CONNECTED is still reported down.

Failures a restart cannot fix do not fail liveness, so they cannot crash-loop the agent's other
offerings: consumers of another Waldur's broker (federation targets) and queue registrations that
Waldur refuses with a 4xx. They are logged at ERROR and retried.

A refused queue registration is logged as one line that starts `Event processing is off for
offering …`: the offering then gets no events, and its orders are picked up only by order
reconciliation (every `WALDUR_SITE_AGENT_RECONCILIATION_PERIOD_MINUTES`, default 60, once they are
30 minutes old). The most common cause is a 409: the queue was registered by another Waldur user,
for example with a staff user's token before the agent was given its own. Waldur allows one owner
per queue, so the line names the owner and the user the agent signs in as. Either run the agent
with the owner's token, or have a staff user delete the agent identity the line names (Waldur
deletes its queue with it) and restart the agent, which registers a new identity and queue.

On SIGTERM the agent stops within a couple of seconds (1.4 s measured), even while it waits in a reconnect
backoff.

## Tested scenarios

Measured against a three-node RabbitMQ 4.4.1 cluster behind nginx, with Waldur Mastermind registering the
queue and `STOMP_UNHEALTHY_AFTER_MINUTES` set to 3:

<!-- pyml disable-num-lines 14 line-length -->
| Scenario | Outcome |
|---|---|
| Rolling restart of all three nodes, the agent's own included | Every test message delivered; a real order processed afterwards |
| The queue's node stopped for 60 seconds | Delivered 9 seconds after the node was back; liveness unaffected; a real order processed |
| The queue's node stopped for 7 minutes | Liveness withheld after 3 minutes; delivered 113 seconds after the node was back; no re-registrations |
| The queue's node killed (SIGKILL) with 5 persistent messages waiting | All 5 delivered after the restart, one of them twice (it was in flight) |
| The queue's node frozen for 2 minutes (`docker pause`) | Subscribed again within 2 seconds of the node answering; liveness unaffected |
| The whole cluster stopped for 2 minutes | Delivered 19 seconds after the cluster was back |
| The agent's RabbitMQ user deleted | Connected as a new user 2 to 4 seconds later |
| The agent's queue deleted | Before the move to quorum queues: no recovery until its RabbitMQ user was deleted as well. Since: Waldur creates the queue again when the agent registers |
| Connections closed and the queue deleted and recreated, 15 times at random intervals | Recovered; nothing lost |
| 10 050 messages published while the agent was stopped | The queue kept 10 000 and refused the other 50 (discarded, no dead-letter queue); all 10 000 handled within 35 seconds of the restart |
| SIGTERM while waiting in a reconnect backoff | Exited in 1.4 seconds |
| Twenty consumers whose queues share a node that stops for 90 seconds | All recovered, the last 68 seconds after the node was back; no Waldur API calls |

## Log messages

<!-- pyml disable-num-lines 17 line-length -->
| Message | Meaning |
|---|---|
| `Event processing is off for offering …` | Waldur refused to register the offering's queue; the line says why and how to fix it, and the watchdog retries every 15 minutes |
| `Broker cancelled the subscription to queue …; subscribing again` | The queue was deleted or replaced, or its node stopped; the agent subscribes again on the same connection |
| `Subscribed to queue … again` | RabbitMQ confirmed that subscription |
| `Received an error not_found … no queue …` | The queue does not exist; RabbitMQ closes the connection |
| `Received an error not_found … process is stopped by supervisor` | The queue exists but its node is down; RabbitMQ closes the connection |
| `Queue … exists but its node is unavailable; waiting for it …` | The agent waits for the node instead of re-registering the queue |
| `Received an error Bad CONNECT Access refused for user …` | The broker does not know the agent's RabbitMQ user (any more) |
| `Registering queue … again: <reason>` | The agent asks Waldur to register the queue again |
| `Queue … was registered again with a new RabbitMQ user; connecting as it from now on` | Waldur replaced the agent's RabbitMQ user; the agent switched to the new one |
| `Connection of queue … closed Ns after CONNECTED, reconnecting in Ms` | The broker accepted the login but refused the queue; the agent backs off |
| `Disconnected from queue …, attempting reconnection` | The connection dropped; the agent reconnects |
| `Failed to connect to STOMP server (attempt N), retrying in Ms` | A connection attempt failed; at the 10th the listener stops and the watchdog takes over |
| `STOMP consumer for offering … has no subscription, subscribing again` | The watchdog found a connection without a confirmed subscription |
| `STOMP recovered for queue …` | The watchdog saw the consumer healthy again |
| `STOMP has been down for N s (threshold M s); withholding the liveness heartbeat` | Liveness is now failing on purpose |

## Operating the broker

- **Rolling restarts of RabbitMQ are safe.** Agents reconnect on their own; each node restart
  delays delivery to the agents whose queues live on that node by seconds.
- **Keep an outage of a queue's node under an hour.** Messages already in the queue survive a
  restart (they are persistent), but they expire after an hour and are discarded.
- **Do not delete an agent's queue.** If it happened, Waldur creates it again when the agent
  registers, or within 5 minutes for older agents (see [above](#the-agents-queue-is-deleted)).
- **After upgrading Waldur to quorum queues**, run `waldur migrate_subscription_queues` to replace
  the remaining classic queues at once (see [above](#waldur-replaces-the-queue)).
- **Behind a proxy or load balancer**, give WebSocket connections a long read timeout (the agent
  sends heartbeats every 10 seconds) and let the proxy try the next node when one refuses the
  connection.
- **To force an agent to reconnect**, close its connection in the RabbitMQ management UI; it
  reconnects and subscribes again within seconds.

## Settings

<!-- pyml disable-num-lines 7 line-length -->
| Variable | Default | Effect |
|---|---|---|
| `WALDUR_SITE_AGENT_STOMP_UNHEALTHY_AFTER_MINUTES` | `15` | How long a consumer may stay down before liveness fails |
| `WALDUR_SITE_AGENT_STOMP_HANDLER_STUCK_AFTER_MINUTES` | `30` | How long one message handler may run before its queue counts as down |
| `WALDUR_SITE_AGENT_HEARTBEAT_PATH` | `/tmp/waldur-site-agent-heartbeat` | The heartbeat file the liveness check reads |
| `WALDUR_SITE_AGENT_RECONCILIATION_PERIOD_MINUTES` | `60` | How often orders, memberships and resources are reconciled with Waldur regardless of events |
| `WALDUR_SITE_AGENT_RESOURCE_STATUS_RECONCILIATION_MINUTES` | `60` | How often every resource's paused/downscaled status is applied again; `0` turns it off |
