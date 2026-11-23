# Experiments (Deliverable 2)

The assignment asks for two controlled experiments: one on **communication / message delivery** and one on
**failure recovery or increased load**. We run:

| # | Family | Independent variable (one at a time) | Command |
|---|---|---|---|
| 1 | Delivery anomalies | message **loss** 0 / 10 / 30 % (alternatives: delay, duplication, reordering) | `python infra/scripts/experiments.py delivery --factor drop` |
| 2 | Load increase | **event rate** x1 / x3 / x9 | `python infra/scripts/experiments.py load --factor rate` |
| (2b) | Component failure | V2X-SERVICE stopped for 60 s | `python infra/scripts/experiments.py failure` |

Experiment 2b is an alternative for the second family; it was already run by Jaime on the Deliverable 1 path (see
`docs/RESULTS.md`). Use it if the load experiment cannot be run, or as an extra.

Every run goes through the complete Deliverable 2 path: simulator (5 vehicles) -> MQTT -> RSU -> SQS ->
V2X-SERVICE -> DynamoDB, and the alerts back through SNS -> RSUs -> MQTT. `infra/scripts/experiments.py` starts the
simulator, reads the RSU counters (`/stats`) before and after each run, samples the SQS depth every 2 s, waits until
the queue is empty, reads the stored events and alerts from DynamoDB and writes one table per experiment to
`results/<experiment>-<factor>-rsu-<timestamp>.csv` (also printed as Markdown, ready for the report). The queue depth
over time of every run goes to `results/<run_id>-queue-depth.csv`; the raw files of every run (config, ground truth,
injected faults, alerts received, events sent) stay in `runs/<run_id>/`.

## Before you start

1. Learner Lab started, fresh credentials in `~/.aws/credentials`, `python infra/aws/bootstrap.py` finished and the
   current version deployed (see `AWS_DEPLOYMENT_GUIDE.md`). Both RSU `/stats` and the service `/report` answer.
2. From the repository root: `pip install -r simulator/requirements.txt` (boto3, paho-mqtt, PyYAML).
3. Nothing else may use the system during an experiment (no demo, no second simulator): runs are matched to their
   events by time window, so runs must not overlap. Both RSU uplinks must be on (the script checks it).
4. The RSU addresses are looked up from the EC2 Name tags `rsu-1` / `rsu-2`; you can also pass `--rsu1 <ip> --rsu2 <ip>`.

Each run uses the accident scenario (5 vehicles, 300 s of model time) at `--time-scale 10` (30 s of wall time, ten
times the real event rate) with a fresh random seed. A whole experiment (3 conditions) takes 3-5 minutes. Add
`--repeats 3` to repeat every condition (recommended if you have the time: one run per condition shows the mechanism,
three give an idea of the variance). `--levels` changes the levels, e.g. `--levels 0.05,0.2`.

## Experiment 1: delivery anomalies (message loss)

    python infra/scripts/experiments.py delivery --factor drop

Conditions: baseline, 10 % loss, 30 % loss. The loss is injected by the simulator between the vehicle and its RSU
(the message is never sent), like radio loss. Variants: `--factor delay` (extra delay of 100-300 ms and 500-1500 ms
per message), `--factor dup` (10 % and 30 % of messages sent twice), `--factor reorder` (shuffle windows of 5 and 20).

| Column | Meaning |
|---|---|
| `generated`, `dropped_injected`, `duplicated_injected` | what the simulator produced and what it injected |
| `published`, `distinct_sent` | MQTT messages sent (with duplicate copies) and distinct events among them |
| `rsu_received`, `rsu_duplicate`, `rsu_invalid`, `rsu_accepted` | edge counters (sum of both RSUs): accepted = received - invalid - duplicate |
| `edge_lost` | distinct events sent but never accepted by an RSU (MQTT loss) |
| `rsu_forwarded` | events the RSUs sent to SQS (critical events + density summaries) |
| `critical_sent`, `critical_stored`, `lost` | critical events (brake, crash, hazard, emergency) sent by the vehicles / stored by V2X-SERVICE / missing |
| `density_stored`, `unexpected_stored` | density events created by the RSUs; vehicle events stored that should have been aggregated (expected 0) |
| `alerts_expected`, `alerts_stored` | hard brakes sent (each must produce exactly one cloud alert) / cloud alerts stored |
| `consistent` | final state is right: nothing lost after the edge, nothing extra, one alert per hard brake |
| `p50_ms`, `p95_ms` | latency of critical events from generation at the vehicle (`event_time`) to arrival at V2X-SERVICE (`cloud_received_time`) |
| `local_alert_p50_ms`, `cloud_alert_p50_ms` | time from the cause event to the vehicle receiving the local (RSU) or the cloud (SNS) alert |
| `max_queue_depth`, `drain_s`, `dead_letter` | peak SQS depth, seconds to empty the queue after the run, messages in the DLQ |

**Required observations** (assignment): accepted -> `rsu_accepted`; processed -> `critical_stored` + `density_stored`
(or `rsu_forwarded`); lost -> `dropped_injected` (injected), `edge_lost` and `lost` (system); duplicates ->
`rsu_duplicate` (and 0 extra stored rows); p95 latency -> `p95_ms`; final-state consistency -> `consistent`.

What to expect and how to read it: the injected loss shows up in `dropped_injected` and lowers `distinct_sent`; if the
system itself loses nothing, `edge_lost` and `lost` stay 0 and `consistent` stays true at every level: the system
cannot recover a message that never left the vehicle, but it must not lose anything that it accepted. With
`--factor dup`, `rsu_duplicate` should equal the duplicate copies (`published - distinct_sent`) and the stored
counts must not change: deduplication at the edge plus idempotent writes in the cloud. With `--factor delay`, the
latency columns grow by roughly the injected delay while the counts stay the same.

## Experiment 2: load increase (event rate)

    python infra/scripts/experiments.py load --factor rate

Conditions: baseline, every publish rate x3 and x9 (`--rate-scale`; at `--time-scale 10` the 5 vehicles publish
about 50, 150 and 450 MQTT messages per second). The simulator emits at most one event per source per 0.1 s step, so
factors above 10 change nothing; for more load use `--factor vehicles` (15 and 30 vehicles) or `--time-scale 20`.
Variant: `--factor burst` (rate x3 / x9 between model seconds 60 and 120). In the middle of each run the script also takes
`docker stats` of the three instances through SSM (`cpu_*` columns; `--no-resources` skips it).

| Column | Meaning |
|---|---|
| `edge_msgs_per_s`, `rsu_received` | throughput at the edge: messages accepted by the RSUs per second of the run |
| `rsu_forwarded`, `stored_total`, `cloud_events_per_s` | what reached the cloud and the cloud throughput (stored events per second) |
| `p50_ms`, `p95_ms`, `density_p95_ms` | latency vehicle -> cloud of critical events; RSU -> cloud of density events |
| `max_queue_depth`, `drain_s` | SQS queue depth (backlog of V2X-SERVICE) |
| `errors`, `error_rate` | `edge_lost + lost + dead_letter`, divided by the distinct events sent |
| `rsu_dropped_overflow` | events the RSU buffer had to discard (expected 0) |
| `cpu_rsu-1`, `cpu_rsu-2`, `cpu_v2x-service` | `docker stats` (CPU %, memory) of each container during the run |

What to expect: the edge throughput grows with the rate while the cloud throughput grows much less, because position
messages are aggregated at the RSU into density events (a fixed number per window); only the emergency events, which
are forwarded one by one, grow with the rate. Watch whether p95 latency, queue depth, errors or RSU CPU start to grow
at the highest level: that is where the edge or the single cloud consumer saturates. If nothing degrades at x9, say so
(and optionally add load with `--factor vehicles --levels 30,60` or `--time-scale 20`).

## Alternative experiment 2b: component failure

    python infra/scripts/experiments.py failure

Starts a run, stops the `v2x-service` container 15 s later through SSM, keeps it down 60 s (`--down-for`) and starts it
again. Events keep arriving in SQS meanwhile, so the queue grows and then drains. Columns: `downtime_s`,
`max_queue_depth`, `unprocessed_at_restart`, `recovery_s` (restart until the queue is empty),
`service_received_since_restart`, `service_duplicate_since_restart` (redeliveries detected), `critical_stored`, `lost`,
`consistent`, `dead_letter`. Expected: nothing lost, nothing processed twice, the queue empties after the restart.

## Edge-cloud disconnection (for the demo, or as an extra experiment)

    curl -X POST "http://<rsu-1 ip>:8080/admin/uplink?up=false"    # RSU keeps buffering, local alerts still work
    curl "http://<rsu-1 ip>:8080/stats"                             # buffered grows, forwarded stops
    curl -X POST "http://<rsu-1 ip>:8080/admin/uplink?up=true"     # backlog flushed, critical events first

## Going straight to SQS (Deliverable 1 path)

Add `--via sqs` to any command: the simulator sends every event to SQS and the RSUs are not involved. The tables then
have the Deliverable 1 columns (`sent`, `accepted_stored`, `lost`, `duplicate_processed`, ...). `docs/RESULTS.md`
contains Jaime's runs of 14-15 November on that path.

## Limits worth stating in the report

- Latency uses the simulator clock (a laptop) and the service clock (EC2); an offset of tens of ms is possible
  (synchronise the laptop clock before the runs). Alert latencies use the laptop clock only for reception and the
  event time of the same laptop, so they are not affected.
- `--time-scale 10` multiplies every rate by ten to stress the system in 30 s runs; say so when comparing with real
  time.
- One repetition per condition shows the mechanism; use `--repeats` for variance. Runs must not overlap in time.
- The accident scenario has few critical events per run (about 40, most of them emergency-vehicle messages), so p95 of
  critical events comes from a small sample.
