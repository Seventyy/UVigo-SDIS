# Defense guide (private study notes, not the report)

How the final code actually works, why it is built this way, what it guarantees and what it does not, and the
questions a Distributed Systems professor is likely to ask. Every file, class and function named here exists in the
repository.

---

## A. Architecture overview

### A.1 The components

| Component | Runs on | Code | Job |
|---|---|---|---|
| Vehicle simulator (5 OBUs) | your laptop | `simulator/` | generates physically plausible traffic (IDM car following on a ring road), turns it into events, publishes them over MQTT to the RSU of the vehicle's current zone, receives alerts |
| RSU x2 | one EC2 instance each, Docker | `services/rsu/` | MQTT broker (Mosquitto) + application: validate, deduplicate, aggregate, local alerts, buffered uplink to SQS, SNS endpoint, relay of cloud alerts |
| SQS `v2x-events` (+ DLQ) | AWS | created by `infra/aws/bootstrap.py` | durable buffer between the edge and the cloud service |
| V2X-SERVICE | EC2, Docker | `services/v2x-service/` | consumes SQS, stores events and per-segment aggregates in DynamoDB idempotently, detects sudden braking, publishes alerts to SNS, dashboard/REST |
| DynamoDB | AWS | tables `v2x-events`, `v2x-windows`, `v2x-alerts` | persistence of raw events, derived state and alerts |
| SNS `v2x-alerts` | AWS | | fan-out of each cloud alert to both RSUs over HTTP |
| ECR + GitHub Actions + SSM | AWS / GitHub | `.github/workflows/ci.yml`, `infra/scripts/deploy.sh` | test, build, publish versioned images, deploy to EC2 |

The road: 12 segments `S00`-`S11` of 100 m on a ring; `S00`-`S05` belong to `rsu-1`, `S06`-`S11` to `rsu-2`
(`simulator/road.py`, `Road.rsu_id`). Every event carries `location.rsu_id`, so vehicles change RSU as they drive.

### A.2 Why it is distributed

The scenario of the assignment (fog, blind crossing) needs a decision in milliseconds near the vehicles, and long-term
aggregation over many places. No single location can do both: the edge is close but small and local; the cloud sees
everything but is far (a round trip of 100+ ms plus queueing). So the work is split: time-critical and local at the
RSU, durable and global in the cloud, connected asynchronously so that each side keeps working when the other is slow
or away.

### A.3 Why each technology

- **MQTT between vehicles and RSU**: lightweight publish/subscribe for many small messages from constrained clients over
  unreliable links; QoS 1 gives acknowledged (at-least-once) delivery to the broker; topics map naturally to
  "my RSU's uplink" (`v2x/<rsu_id>/up`) and "my RSU's alerts" (`v2x/<rsu_id>/alerts`). The broker runs inside the RSU
  container, so the edge works without the cloud.
- **SQS for events**: decouples producers (RSUs) from the consumer (V2X-SERVICE) in time and rate. The RSU only needs
  SQS to accept the message; the service reads at its own pace, can be stopped or redeployed, and nothing is lost
  (retention 4 days). Failed messages are retried and finally parked in a dead-letter queue.
- **SNS for alerts**: one alert must reach *every* RSU (fan-out), immediately, pushed. A queue is point-to-point and
  pull-based; SNS is one-to-many and push (HTTP POST to each RSU). The service does not need to know how many RSUs
  exist or where they are: each RSU subscribes itself.
- **Separate event and alert paths**: telemetry is high-volume and can wait; alerts are rare and urgent. If alerts
  travelled through the event queue they would wait behind thousands of routine messages (head-of-line blocking).
- **DynamoDB**: serverless, conditional writes and transactions make idempotency easy; TTL cleans old raw events.
- **Local processing at the RSU**: reduces latency for safety decisions (local alert in ~50 ms instead of a cloud round
  trip), reduces cloud traffic (positions are aggregated), and keeps the edge useful during a cloud outage (buffering).

---

## B. The event path, step by step

Follow one hard-braking event of `veh-0001` on `S05`.

1. **Generation** (`simulator/engine.py`, `Simulator.step`). The IDM model (`simulator/mobility.py`, `idm_accel`)
   gives the vehicle a deceleration of 4 m/s² or more (`HARD_BRAKE`) because the car in front crashed. `_event()`
   builds the JSON: `event_id` (UUIDv4 from a seeded RNG, so a run is reproducible), `source_id`, `source_type`,
   per-source `seq`, `event_type="brake"`, `event_time` (laptop wall clock, ISO 8601 UTC), `location`
   (`segment_id`, `rsu_id`, lane, x, y), `payload` (`decel_mps2`, `speed_before_mps`), `schema_version`.
2. **Fault injection** (`simulator/faults.py`, `FaultInjector.submit/due`). Only in experiments: drop, duplicate,
   delay or reorder the event before it is sent.
3. **MQTT publish** (`simulator/transport.py`, `MqttTransport.send`). The transport picks the connection of
   `location.rsu_id` (`rsu-1`), publishes to `v2x/rsu-1/up` with QoS 1, records the vehicle as attached to `rsu-1` and
   the event id in `sent`. It skips events with `source_type: rsu` (the simulator's own density reports): the real RSU
   produces those.
4. **Broker -> RSU application** (`services/rsu/rsu_app.py`, `on_message`). The Mosquitto broker in the container
   delivers it (QoS 1) to the application's subscription; `on_message` calls `rsu.on_message(payload)`.
5. **Validation** (`services/rsu/rsu_core.py`, `Rsu.on_message`). `json.loads` + JSON Schema
   (`schema/v2x-event.schema.json`, Draft 2020-12, the same schema the service uses). Invalid -> counted as
   `invalid`, dropped.
6. **Deduplication**. `_seen(self._seen_events, event_id)`: an `OrderedDict` used as a bounded set of the last 10 000
   ids. Already seen -> `duplicate`, dropped. Otherwise `trace.rsu_received_time` is added.
7. **Aggregation / filtering**. `position` events are only recorded (`self._positions[segment][vehicle] = speed`) and
   not forwarded. Every `AGG_WINDOW_S` (5 s) `density_loop()` calls `flush_density()`, which creates one `density`
   event per segment that had positions (vehicle count, mean speed) with a new UUID, `source_type: rsu` and its own
   `seq`. Critical types (`brake`, `crash`, `hazard`, `emergency`, `collision_risk`, set `CRITICAL`) go on at once.
8. **Local alert** (section C.1) for `brake` >= 4 m/s² and `crash`, before buffering.
9. **Uplink buffer** (`UplinkBuffer.put`). Two FIFO deques, `critical` and `routine`, with one size limit (5000).
   Overflow drops the oldest routine event first (`dropped_overflow`).
10. **SQS send** (`uplink_loop` in `rsu_app.py`). A sender thread `take(10)`s (critical first), stamps
    `trace.rsu_forward_time`, calls `SqsSender.send` -> `send_message_batch`. Events in `Failed` entries, or the whole
    batch if the call raised, are `put_back` at the front, in order, and retried with backoff 0.5, 1, 2 ... 30 s. With
    the uplink switched off (`POST /admin/uplink?up=false`, `rsu.uplink_up = False`) the loop leaves everything in the
    buffer.
11. **SQS**. Standard queue: stores the message redundantly; delivers at least once; no ordering guarantee.
12. **Consume** (`services/v2x-service/app.py`, `consume`). Long polling (`WaitTimeSeconds=20`, up to 10 messages).
    Each body is parsed (floats as `Decimal` for DynamoDB) and validated against the schema; invalid -> counted and
    deleted (retrying would never fix it).
13. **Idempotent persistence** (`process`). One DynamoDB transaction (`transact_write_items`) with two operations:
    put the event into `v2x-events` *only if* `attribute_not_exists(event_id)`, and `ADD` its contribution to the
    10-second window of its segment in `v2x-windows` (event count, speed sum, brake count). If the event already
    exists the whole transaction is cancelled (`ConditionalCheckFailed`) -> counted as `duplicate`, nothing changes.
    So the aggregate is never counted twice either. `trace.cloud_received_time` is stored with the event; TTL
    `expire_at` = now + 24 h.
14. **Acknowledgement**. Only after `process` returns does the consumer `delete_message`. If it raised (DynamoDB
    throttling, crash), the message is *not* deleted: it becomes visible again after the visibility timeout (30 s) and
    is retried; after 5 receives SQS moves it to `v2x-events-dlq`.

---

## C. The alert paths

### C.1 Local alert (edge only)

`Rsu._local_alert(ev)` in `rsu_core.py`, called inside `on_message` for critical events:

- `crash` -> `local_crash`, severity 3, `alert_id = local-crash:<event_id>`;
- `brake` with `decel_mps2 >= LOCAL_BRAKE_DECEL` (4) -> `local_hard_braking`, severity 2 if >= 7 m/s² else 1,
  `alert_id = local-brake:<event_id>`.

It calls `publish_alert` (rsu_app.py), which publishes to `v2x/<rsu_id>/alerts` with QoS 1. It runs on the MQTT
thread, before the event even enters the uplink buffer, and does not touch SQS, SNS or the network to AWS. That is
why it works with the uplink switched off (demonstrated in the demo and in `tests/integration/test_e2e_local.py`).
The cause event is still forwarded to the cloud as usual.

### C.2 Cloud alert generation

In `process()` of the service, after the event was stored for the first time: `alerts.build_alert(ev, now)` returns a
`sudden_braking` alert for `brake` events with `decel_mps2 >= 4` (severity 2 at >= 7), with the deterministic id
`brake:<event_id>`. The alert is written to `v2x-alerts` with `attribute_not_exists(alert_id)`; only if that write
succeeds is it published (so a duplicate can never cause a second publish). `alerts.publish_alert(sns, topic, alert)`
publishes the alert JSON as the SNS `Message` (with `alert_type`/`origin` message attributes) and retries up to 3
times (0.2, 0.4, 0.8 s). It never raises: the event is already stored, and raising would only cause an SQS redelivery
that would be discarded as a duplicate. Results are counted in `/report` (`sns_published`, `sns_errors`).

### C.3 SNS delivery to the RSUs

At start-up each RSU (`subscribe_to_alerts` in rsu_app.py) computes its endpoint (`sns_endpoint_url`:
`http://<public IP from instance metadata>:8080/sns?rsu=<id>`), calls `create_topic` (idempotent, returns the ARN)
and `subscribe` with protocol `http`. SNS then POSTs a `SubscriptionConfirmation` to `/sns`; the handler checks that
the `TopicArn` ends with `:v2x-alerts` and that `SubscribeURL` is `https://*.amazonaws.com`, and visits it. Finally
`remove_stale_subscriptions` unsubscribes this RSU's older endpoints (previous public IPs, same `?rsu=` marker).

For each alert SNS POSTs a `Notification` (body = JSON envelope, `Content-Type: text/plain`, so the handler reads the
raw body); the alert is `json.loads(body["Message"])`. SNS retries failed deliveries according to its HTTP delivery
policy. HTTP instead of HTTPS: accepted by the course staff (SNS requires a publicly trusted certificate for HTTPS).

### C.4 RSU -> vehicles

`Rsu.on_cloud_alert` validates against `schema/v2x-alert.schema.json`, deduplicates by `alert_id` (SNS may deliver
twice), and applies the **relevance rule**: relay if the alert is for this RSU's zone (`location.rsu_id`) or its
severity is >= 2; otherwise count `alerts_filtered`. Relayed alerts go to `v2x/<rsu_id>/alerts`. The simulator logs
each received alert with the RSU and the vehicles attached to that RSU at that moment
(`[alert] rsu-1 -> veh-0001,... | cloud sudden_braking ...`) and writes `runs/<id>/alerts_received.jsonl`.

### C.5 Why local alerts do not need AWS

The decision needs only the event itself and a threshold, both available at the RSU; the broker is in the same
container; the alert goes back on the same MQTT connection. AWS is only involved in the asynchronous uplink, which is
decoupled by the buffer. Measured in local runs (AWS emulated): local alert ~50 ms after the event, cloud alert
100-1000 ms later. Use your AWS numbers (`local_alert_p50_ms`, `cloud_alert_p50_ms`) in the defense.

---

## D. Code walkthrough

### `services/rsu/` (Jan)

- `rsu_core.py` - pure logic, no network (unit-testable). `UplinkBuffer` (`put`, `take`, `put_back`,
  `dropped_overflow`); `Rsu` (`on_message`, `flush_density`, `_local_alert`, `on_cloud_alert`, `snapshot`,
  `record_forwarded`). A `threading.Lock` protects counters and caches because three threads use them (MQTT thread,
  uplink thread, HTTP handlers).
- `rsu_app.py` - wiring. Environment (`RSU_ID`, `EVENTS_QUEUE`, `ALERTS_TOPIC`, `AGG_WINDOW_S`, `BUFFER_MAX`,
  `LOCAL_BRAKE_DECEL`, `PUBLIC_HOST`, `PUBLIC_HTTP_PORT`, `SNS_ENDPOINT`, `MQTT_HOST`/`MQTT_PORT`, `START_BROKER`,
  `UPLINK_DRY_RUN`). `lifespan` starts Mosquitto as a subprocess, connects the paho client (auto-reconnect 1-5 s), and
  starts three daemon threads: `uplink_loop`, `density_loop`, `subscribe_to_alerts`. HTTP (FastAPI/uvicorn on 8080):
  `GET /health`, `GET /stats`, `POST /admin/uplink?up=`, `POST /sns`. `SqsSender` resolves the queue URL lazily and
  maps `Failed` batch entries back to events; `DryRunSender` logs instead (no AWS).
- `mosquitto.conf` - listener on all interfaces, anonymous, larger in-flight/queue limits (the defaults dropped
  messages in bursts). `Dockerfile` - python:3.12-slim + mosquitto + app + schemas. `feed_rsu.py` - small manual test
  tool (stdin -> MQTT).

### `simulator/` (Jaime; D1 base)

- `__main__.py` - CLI (`--scenario`, `--seed`, `--vehicles`, `--duration`, `--transport sqs|mqtt|stdout`,
  `--rsu1/--rsu2`, `--rate-scale`, `--time-scale`, `--drop/--dup/--delay-ms/--reorder-window/--burst`, `--linger`);
  writes `runs/<run_id>/` (`config.json`, `groundtruth.jsonl`, `faults.jsonl`, `summary.json`, and for MQTT
  `alerts_received.jsonl`, `sent.csv`).
- `engine.py` - `Simulator.step()` advances the model by `DT` = 0.1 s, applies scenario injections (crash, hazard,
  emergency vehicle), emits brake/hazard/emergency/position (and density) events; `run()` paces it to wall time
  (`time_scale`) and passes events through the `FaultInjector` to the transport. `_periodic` schedules periodic events
  (at most one per source per step).
- `mobility.py` - IDM (`idm_accel`, `step`); `road.py` - geometry and RSU zones; `scenario.py` - YAML scenarios
  (`scenarios/accident.yaml`, `baseline.yaml`); `faults.py` - `FaultInjector`; `groundtruth.py` - JSONL logs.
- `transport.py` - `MqttTransport` (one paho client per RSU, client id `sim-<run_id>-<rsu_id>`, subscribes to the
  alert topic in `on_connect` so it is restored after a reconnect, QoS 1, waits for unacknowledged publishes in
  `close()` and lingers for late alerts), `SqsTransport` (D1 path, batches of 10 with retries), `StdoutTransport`.

### `services/v2x-service/` (Jaime; D1 base)

- `app.py` - module-level boto3 clients (region from `AWS_DEFAULT_REGION`), `consume()` thread, `process(ev)`,
  `topic_arn()` (resolves `v2x-alerts` by name or `ALERTS_TOPIC_ARN`), endpoints `GET /health` (503 if SQS was not
  polled for 60 s), `GET /report` (counters + queue depth), `GET /alerts` (last 100 alerts), `GET /` (dashboard.html,
  refreshes every 2 s).
- `alerts.py` - `build_alert`, `publish_alert` (no AWS imports: unit-testable with a fake client).

### `infra/` (Jaime; bootstrap and deployment completed during integration)

- `aws/bootstrap.py` - `ensure_queues`, `ensure_tables`, `ensure_topic`, `ensure_repos`, `ensure_security_groups`,
  `latest_ami` (public SSM parameter for Amazon Linux 2023), `ensure_instances` (finds instances by `Name` tag, starts
  stopped ones, launches missing ones with user data, `LabInstanceProfile`, IMDSv2 hop limit 2, tags `Role`/`RsuId`),
  `summary`. Idempotent; tested against moto (`tests/unit/test_bootstrap.py`).
- `aws/userdata-service.sh`, `aws/userdata-rsu.sh` - install Docker and `/opt/v2x/deploy.sh <tag>`.
- `scripts/deploy.sh` - SSM Run Command by `Role` tag, waits for each instance, prints output and fails on error (CI
  uses it). `scripts/build_push.sh` - manual build (linux/amd64) and push.
- `scripts/experiments.py` + `scripts/v2xlab.py` - experiments (section F). `scripts/watch_stats.py` - live counters.
- `local/init_local.py` + `docker-compose.local.yml` - local stack with moto.

### `.github/workflows/ci.yml` (Jan)

`tests` (pytest with all dependencies) -> `images` (build both; on main/tags push `<repo>:<commit SHA>`) -> `deploy`
(main only, `infra/scripts/deploy.sh <SHA> all`). `e2e` runs the integration test in parallel (informative). Secrets
are the Learner Lab session credentials; no credentials are stored in the repository or the images (the instances
use their instance profile). `aws-check.yml` and `ecr-smoke.yml` are manual connectivity checks from D1.

### Contracts: `docs/CONTRACTS.md` and `schema/` (Jan)

The agreement between the two developers: identifiers, MQTT topics and QoS, RSU treatment of each event type, alert
types and ids, SQS/SNS message formats, ports and tags, environment variables. `schema/v2x-event.schema.json` and
`schema/v2x-alert.schema.json` are enforced by the RSU, the service and the tests (`tests/contract/`).

---

## E. Distributed systems concepts (what the code really guarantees)

- **Asynchronous messaging / decoupling.** Producers never wait for consumers: the RSU only waits for SQS to accept a
  batch; the service polls when it is ready. Each side can fail or be redeployed independently (space, time and rate
  decoupling). The alert path is push (SNS) because alerts are urgent and fan-out.
- **Delivery semantics, hop by hop.**

| Hop | Mechanism | Guarantee |
|---|---|---|
| vehicle -> broker | MQTT QoS 1 | at-least-once while connected (duplicates possible) |
| broker -> RSU app | MQTT QoS 1 subscription | at-least-once |
| RSU -> SQS | in-memory buffer + `SendMessageBatch` + retry | at-least-once while the RSU process lives (a lost response can cause a resend); bounded by `BUFFER_MAX` |
| SQS -> service | delete after successful write, visibility timeout, DLQ | at-least-once; poison messages to the DLQ after 5 tries |
| service -> SNS | publish with 3 retries | best effort after storing the alert |
| SNS -> RSU | HTTP with SNS retry policy | at-least-once (RSU deduplicates by `alert_id`) |
| RSU -> vehicle | MQTT QoS 1, not retained | at-least-once to connected vehicles; a disconnected vehicle misses it |

  End to end: **at-least-once delivery with idempotent processing**, i.e. the *effect* of each event on the stored
  state happens once. There is **no exactly-once delivery**, and we never claim it.
- **Duplicates and idempotency.** Duplicates arise from QoS 1 retransmissions, SQS redelivery, a resend after a lost
  SQS response, SNS retries, and on purpose in experiments. Defences: RSU dedup cache (last 10 000 event ids);
  conditional transactional write on `event_id` in the service (the window aggregate is in the same transaction, so it
  cannot be double counted); deterministic `alert_id` derived from the cause event plus conditional put; RSU dedup of
  alerts by `alert_id`.
- **Retries and backoff.** RSU uplink: exponential 0.5 -> 30 s, reset on success. Service: SQS visibility timeout as
  implicit retry, max 5 receives. SNS publish: 3 quick retries. SNS -> HTTP: SNS's own policy. Simulator SQS transport:
  retries failed batch entries.
- **Buffering and failure recovery.** Cloud link down -> the RSU keeps events (critical first, bounded, drop-oldest
  routine on overflow) and flushes on recovery. Service down -> SQS keeps messages for 4 days; on restart the service
  drains the backlog (measured by Jaime: 60 s down, 1760 messages waiting, drained in 88 s, 0 lost, 1 redelivery
  discarded as duplicate). Instance restart -> containers restart (`--restart unless-stopped`), the RSU resubscribes
  with its new IP. Not covered: the RSU buffer is in memory (lost if the RSU container itself dies while disconnected).
- **Ordering.** Not guaranteed end to end: MQTT per connection is ordered, but the RSU sends critical before routine,
  SQS standard may reorder, and experiments inject reordering. The design does not need order: each event carries
  `seq` and `event_time` to reconstruct it, aggregates use commutative `ADD`, and alerts depend on one event only.
  FIFO SQS would add ordering per group at the cost of throughput, and is not needed.
- **Eventual consistency.** Window aggregates converge once every event is processed; `/alerts` uses a DynamoDB scan
  (eventually consistent read); different RSUs can see an alert at slightly different times. Experiments check the
  *final* state after the queue drains (`consistent` column).
- **Edge vs cloud.** The edge holds local, short-lived state (dedup cache, current window) and makes immediate
  decisions; the cloud holds durable, global state. Aggregation at the edge cuts cloud traffic (fewer than 10 % of the MQTT
  messages reached SQS in local runs of the accident scenario) and keeps it nearly flat when the position rate grows.
- **Latency, throughput, p95.** Latency = `cloud_received_time - event_time` (vehicle generation to service
  reception; includes MQTT, RSU processing, buffering, SQS wait, consumer queueing). Throughput = events per second at a
  stage (`edge_msgs_per_s`, `cloud_events_per_s`). p95 = the value below which 95 % of the samples fall: it describes
  the tail that users actually notice, unlike the mean, which hides spikes. Caveat: two clocks (laptop and EC2), so an
  offset of tens of ms is possible; alert latency at the vehicle uses only the laptop clock.

---

## F. Experiments

### F.1 Experiment 1 - delivery anomalies (loss)

- **What**: inject message loss between vehicle and RSU at 0 / 10 / 30 % (`experiments.py delivery --factor drop`;
  alternatives `delay`, `dup`, `reorder`), everything else fixed (accident scenario, 5 vehicles, `--time-scale 10`).
- **Why**: radio links lose messages; the question is whether the system loses or corrupts anything *beyond* what the
  channel lost, and how latency behaves.
- **How it is measured** (`v2xlab.edge_run_metrics` + RSU counters): the simulator records every distinct event it
  published (`sent.csv`) and every injected fault; the RSU counters give what the edge accepted; DynamoDB gives what
  the cloud stored (critical events matched by id; density events counted separately); alerts are matched by
  `brake:<event_id>`.
- **Reading**: `dropped_injected` grows with the level; if `edge_lost = 0` and `lost = 0` and `consistent = True`, the
  system delivered everything it received, exactly once in effect. Loss is not recovered (no application-level
  retransmission from vehicles; position loss is tolerated by design because the next position replaces it).
  With `dup`, `rsu_duplicate` = injected copies and nothing extra is stored. With `delay`, p95 grows by roughly the
  injected delay.
- **Cannot conclude**: behaviour of real radio, effect of loss on safety decisions, statistical significance from one
  run per condition.

### F.2 Experiment 2 - load increase (event rate)

- **What**: multiply every publish rate by 1 / 3 / 9 (`experiments.py load --factor rate`), i.e. ~50 / 150 / 450 MQTT
  messages per second at `--time-scale 10`.
- **Measured**: edge throughput, cloud throughput, p95 latency (critical events, and RSU -> cloud for density), SQS
  depth and drain time, error rate, RSU buffer overflow, `docker stats` CPU of each container (via SSM).
- **Reading**: edge throughput scales with the rate; cloud throughput grows much less (aggregation), mostly through
  emergency-vehicle events, which are forwarded individually. Degradation (rising p95, queue depth, CPU near 100 %,
  errors) at the top level would show the bottleneck: the single-threaded RSU application (JSON Schema validation per
  message) or the single sequential consumer in the service.
- **Limits**: one laptop generates the load (it may itself be the bottleneck); the simulator emits at most one event
  per source per 0.1 s step (rate factors above 10 have no effect); short runs.

### F.3 Alternative - component failure

Stop V2X-SERVICE for 60 s during a run (`experiments.py failure`). Shows SQS buffering (queue growth), recovery time,
redeliveries (visibility timeout) detected as duplicates, final consistency. Jaime's results on the D1 path are in
`docs/RESULTS.md`.

---

## G. Likely questions with model answers

**1. Why MQTT between vehicles and RSU and not HTTP or SQS directly?**
MQTT is designed for many small messages from constrained, intermittently connected clients: one persistent TCP
connection, 2-byte headers, publish/subscribe, QoS levels, and automatic reconnection. Vehicles also need to *receive*
alerts pushed to them; with HTTP they would have to poll. SQS directly from vehicles would put every vehicle on the
cloud path and remove the edge (that was the D1 design).

**2. What does QoS 1 give you and what does it cost?**
At-least-once between client and broker: the publisher keeps the message until the broker's PUBACK, and retransmits
otherwise. The cost is possible duplicates, which the RSU removes by `event_id`. QoS 2 (exactly-once handshake) would
cost two extra round trips per message and still not give end-to-end exactly-once (the RSU -> SQS hop would remain
at-least-once), so deduplication by id is needed anyway.

**3. Why a standard SQS queue and not FIFO?**
We do not need ordering (aggregates are commutative, alerts depend on one event, `seq`/`event_time` allow reordering
afterwards) and we handle duplicates by idempotency, so FIFO's ordering and 5-minute deduplication buy nothing, while
limiting throughput per message group.

**4. Explain the visibility timeout and the DLQ settings.**
When the service receives a message it becomes invisible for 30 s. If the service deletes it in time, done; if the
service crashes, it reappears and is retried. 30 s is far above the processing time (one DynamoDB transaction), so no
redelivery during normal processing, but short enough for a quick retry after a crash. After 5 receives the message
is moved to `v2x-events-dlq` (retention 14 days) so a poison message cannot block or loop forever.

**5. How do you guarantee that a duplicated event is not counted twice?**
At the edge, the RSU drops ids it has seen (last 10 000). In the cloud, `process()` writes the event with
`attribute_not_exists(event_id)` *in the same transaction* as the window aggregate update, so either both happen once
or neither. The alert id is derived from the event id and written conditionally before publishing. Verified by the
duplication experiment and unit tests.

**6. Is your system exactly-once?**
No. Delivery is at-least-once on every hop; processing is idempotent, so the effect on state is as if each event was
processed once. Alerts to vehicles are at-least-once to vehicles connected at that time.

**7. What happens if the RSU loses its connection to AWS?**
Local processing and local alerts continue. Events go to the in-memory buffer (critical and routine queues, 5000 max).
The sender retries with exponential backoff (0.5 s to 30 s); on success it flushes critical events first. If the
buffer fills, the oldest routine (density) events are dropped first, counted in `dropped_overflow`. Demonstrated with
`POST /admin/uplink?up=false`.

**8. And if V2X-SERVICE crashes?**
Producers are unaffected; messages accumulate in SQS (retention 4 days). Messages being processed at crash time are
redelivered after 30 s and recognised as duplicates if they had been stored. On restart the consumer drains the
backlog. Docker restarts the container automatically (`--restart unless-stopped`).

**9. Why SNS for alerts and not a second SQS queue?**
Alerts must reach all RSUs (fan-out) and must be pushed immediately. With queues we would need one queue per RSU and
the service would have to know them all; with SNS each RSU subscribes itself and the service publishes once. Separating
alerts from events also avoids alerts waiting behind telemetry.

**10. How does an RSU subscribe to SNS, and what about the changing public IP?**
At container start it reads its public IP from the instance metadata, subscribes `http://<ip>:8080/sns?rsu=<id>`,
confirms by visiting the `SubscribeURL` SNS sends, and removes its older subscriptions (same `?rsu=` marker). After a
Learner Lab restart the container restarts with the new IP and does it again. Why HTTP: SNS requires a publicly trusted
certificate for HTTPS endpoints, which we do not have for a changing IP; the staff accepted HTTP.

**11. How do you protect `/sns` from fake alerts?**
The handler only accepts bodies whose `TopicArn` is our topic, only visits confirmation URLs on `https://*.amazonaws.com`,
and validates the alert against the schema. It does not verify the SNS message signature, so a determined attacker who
knows the ARN could inject an alert: in production we would verify the signature (SNS signs every message with a
certificate from `sns.<region>.amazonaws.com`) and use HTTPS. `/admin/uplink` is also unauthenticated: acceptable only
in the lab.

**12. Why do RSUs relay cloud alerts of the other zone?**
Relevance rule: an RSU relays an alert if it is for its own zone or has severity >= 2. Low-severity alerts are local
information; severe ones are useful to everyone approaching. It is a simple, explainable filter; a real system would use
distance and direction.

**13. What edge processing does the RSU do and why is it useful?**
Validation (bad data never reaches the cloud), deduplication, aggregation of positions into one density event per
segment every 5 s (most MQTT traffic never leaves the edge), prioritisation (critical events first, density can be
sacrificed), local alerts. This cuts latency for safety and cloud traffic and cost.

**14. How is latency measured, and what are its limits?**
`event_time` is stamped by the simulator at generation, `cloud_received_time` by the service when it processes the
event; p95 over the critical events of a run. It includes queueing at every stage. Limits: two different clocks (NTP on
EC2, the laptop's clock), small samples per run.

**15. What did the load experiment show?** *(answer with your AWS numbers)*
Structure of the answer: edge throughput grew ~linearly with the rate (x3, x9); cloud throughput grew much less because
of aggregation; p95/queue depth/CPU did or did not grow at x9, which tells where the bottleneck would be (RSU
application thread vs the single consumer). Avoid claiming more than the three conditions show.

**16. Why is persistence in DynamoDB modelled like this?**
`v2x-events` keyed by `event_id`: the key *is* the idempotency check. `v2x-windows` keyed by segment + 10-second window:
derived state that a dashboard or traffic authority would query by place and time; updated with atomic `ADD`.
`v2x-alerts` keyed by `alert_id` (deterministic). On-demand capacity (no capacity planning for a bursty lab load); TTL
of 24 h on raw events and windows to keep the tables small; alerts kept.

**17. How does the CI/CD pipeline deploy, and how do you know which version is running?**
On every push: tests and image builds. On `main`: both images are pushed to ECR tagged with the commit SHA, then
`deploy.sh` runs `/opt/v2x/deploy.sh <SHA>` on every instance tagged `Role=v2x-service` or `Role=rsu` through SSM Run
Command (no SSH, no keys). The running version is the SHA of the image (`docker ps` on the instance, or the CI log).
Rollback = deploy an older SHA.

**18. Why does the instance not need AWS keys?**
EC2 instances get temporary credentials from their instance profile (`LabInstanceProfile`) through the metadata
service; boto3 inside the container finds them automatically (IMDSv2, hop limit 2 so a container one network hop away
can reach it). Nothing secret is baked into images or stored on disk.

**19. What are the main weaknesses of your design?**
In-memory RSU buffer and dedup cache (lost on RSU restart); single consumer thread in the service (throughput limit,
no horizontal scaling yet; scaling out is possible because processing is idempotent); SNS publish failures are counted
but not retried later (alert stored but not delivered); HTTP without signature verification; vehicles that are
disconnected miss alerts (no retained/persistent sessions); clocks not synchronised for latency.

**20. How would you scale to thousands of vehicles?**
More RSUs (each zone independent), several service consumers (SQS distributes messages; idempotent writes make
concurrency safe), batch writes, MQTT persistent sessions, perhaps MQTT in the cloud (AWS IoT Core) to aggregate many
RSUs. The architecture already decouples every stage, so each can be scaled separately.

---

## H. Who did what (for questions about the integration)

- **Jan (primary branch `main`)**: RSU (`services/rsu/`), contracts (`docs/CONTRACTS.md`), alert schema, CI/CD,
  `infra/aws/bootstrap.py` and RSU user data, unit tests of the RSU and bootstrap.
- **Jaime (`development_jaime`)**: simulator MQTT transport, SNS publishing in V2X-SERVICE (`alerts.py`), experiment
  tooling (`experiments.py`, `v2xlab.py`), first infrastructure script, design and experiment documentation, D1-path
  results.
- **Integration (merge commit + follow-up commits on `main`)**: one bootstrap (Python, with Jaime's queue settings
  and `Role=rsu` tagging), RSU user data on port 8080 (the port the RSU really serves), simulator aligned with the
  contract (client ids, default port of `rsu-2`, alert log format), CI building/publishing/deploying both images,
  SSM deployment script, RSU SNS robustness (stale subscriptions, endpoint override), experiments through the RSUs plus
  the load experiment, the emergency-vehicle rate fix in the simulator, the local end-to-end test and the local stack.
