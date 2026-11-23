# Live demonstration guide (8-12 minutes)

Goal: show the complete system working end to end, the edge doing its job without the cloud, and the experiments.
Everything shown here is mandatory functionality; nothing depends on optional features. All commands run on your
laptop in the repository root (Git Bash on Windows) unless marked [Console] or [Browser].

## Before the session (30 minutes before)

1. [Console] Start Lab. [Local] fresh credentials in `~/.aws/credentials`, `aws sts get-caller-identity`.
2. `python infra/aws/bootstrap.py` -> note the three IPs (they changed since the last session).
3. Wait 1 minute, then `python infra/scripts/watch_stats.py --once`: all three answer, both RSUs `confirmed=True`.
   If not: `bash infra/scripts/deploy.sh <last tag>` (Part 5 of `AWS_DEPLOYMENT_GUIDE.md`).
4. Rehearsal run (also warms up DynamoDB): `python -m simulator --transport mqtt --rsu1 <rsu1-ip>:1883 --rsu2
   <rsu2-ip>:1883 --time-scale 10 --seed 1000` and check that alerts appear.
5. Have the experiment tables ready: `results/delivery-drop-rsu-*.csv` and `results/load-rate-rsu-*.csv` (produced
   beforehand with `docs/EXPERIMENTS.md`), plus the chart or table you put in the report.
6. Keep `docker-compose.local.yml` built on the laptop (`docker compose -f docker-compose.local.yml build`) for the
   fallback, and Docker Desktop running.
7. Export the IPs in every terminal you will use, to avoid typing them:

```bash
export RSU1=<rsu1-ip> RSU2=<rsu2-ip> SVC=<service-ip>
```

Windows / screen layout:

| Window | Content |
|---|---|
| T1 (terminal) | simulator: the vehicles, and the alerts they receive |
| T2 (terminal) | `python infra/scripts/watch_stats.py --rsu1 $RSU1 --rsu2 $RSU2 --service $SVC` (counters every second) |
| T3 (terminal) | commands (curl, aws) |
| Browser tab 1 | dashboard `http://<service-ip>:8080` |
| Browser tab 2 | AWS Console: EC2 instances, SQS `v2x-events`, SNS `v2x-alerts` subscriptions, DynamoDB tables, ECR |
| Browser tab 3 | GitHub Actions: the last green run of `V2X CI/CD` |
| Optional | Session Manager on `rsu-1` with `sudo docker logs -f v2x-rsu` (shows the RSU activity line every 5 s) |

## Sequence

### 1. Architecture (1 min)

Show the diagram in `README.md`. Say the three paths in one sentence each: event path (vehicle -> RSU -> SQS ->
V2X-SERVICE -> DynamoDB), alert path (V2X-SERVICE -> SNS -> both RSUs -> vehicles; plus local alerts at the RSU),
DevOps path (GitHub Actions -> ECR -> EC2 through SSM).

### 2. Deployment (1.5 min)

- Browser tab 3: the last CI run: tests -> build both images -> push to ECR -> deploy via SSM (open the deploy log:
  `Success` for `Role=v2x-service` and for both `Role=rsu` instances).
- [Console] ECR: `v2x-rsu` and `v2x-service` with the commit SHA as tag. EC2: three instances `v2x-service`, `rsu-1`,
  `rsu-2`, each with its own public IP (two RSUs on two different instances).
- T3, the SNS subscriptions the RSUs created themselves:

```bash
aws sns list-subscriptions-by-topic --topic-arn $(aws sns create-topic --name v2x-alerts --query TopicArn --output text) \
  --query "Subscriptions[].Endpoint" --output table
```

  Expected: `http://<rsu1-ip>:8080/sns?rsu=rsu-1` and `http://<rsu2-ip>:8080/sns?rsu=rsu-2`.

### 3. Normal operation: telemetry, local alert, cloud alert (3 min)

T2 is already running. T1:

```bash
python -m simulator --scenario simulator/scenarios/accident.yaml --transport mqtt \
  --rsu1 $RSU1:1883 --rsu2 $RSU2:1883 --time-scale 3 --seed 42 --linger 10
```

Point at, in this order:

1. T1 `[mqtt] connected to rsu-1` / `rsu-2`: five vehicles, one MQTT connection per RSU; each event goes to the RSU of
   its segment (`location.rsu_id`): veh-0001..0003 start in rsu-1's zone, veh-0004..0005 in rsu-2's.
2. T2: `recv` grows on **both** RSUs (about 15 messages/s in total at `--time-scale 3`), `fwd` grows far less: position messages are
   aggregated into one density event per segment every 5 s; only critical events are forwarded one by one.
   The service `stored` follows `fwd`; `queue` stays near 0.
3. After ~20 s (model second 60) the crash. T1 shows within a second:

```text
[alert] rsu-2 -> veh-0002,... | rsu local_crash sev=3: Crash by veh-0002 on S06 (local)
[alert] rsu-1 -> veh-0001,... | rsu local_hard_braking sev=2: Hard braking by veh-0001 on S05 (local)
[alert] rsu-1 -> veh-0001,... | cloud sudden_braking sev=2: Sudden braking by veh-0001 on S05
[alert] rsu-2 -> veh-0002,... | cloud sudden_braking sev=2: Sudden braking by veh-0001 on S05
```

   - `origin rsu`: **local alerts**, created by the RSU the moment the event arrived, sent straight back over MQTT.
   - `origin cloud`: the same brake went RSU -> SQS -> V2X-SERVICE, which stored it, created `sudden_braking` and
     published it to SNS; SNS delivered it to **both** RSUs over HTTP and each relayed it to its vehicles over MQTT
     (severity 2, so also the RSU of the other zone). It arrives a few hundred ms after the local one: that is the
     edge vs cloud point of the assignment.
   - T2: `local=1` on both RSUs, `cloud_in=1` on both, service `alerts=1 sns_ok=1`.
4. Browser tab 1: the dashboard shows the counters and the alert.
5. T3, persistence:

```bash
aws dynamodb scan --table-name v2x-alerts --max-items 2 --query "Items[].[alert_id.S,alert_type.S,severity.N]" --output table
aws dynamodb scan --table-name v2x-events --select COUNT
```

   Mention: `alert_id = brake:<event_id>`, deterministic, so a duplicate event can never create a second alert.

(The rest of the run: a hazard on S07 at model second 120 and an ambulance from model second 180; the run ends after
100 s.) **If you have to repeat this step, change the seed** (`--seed 43`, `44`...): the same seed produces the same event
ids, which the RSUs and the service correctly discard as duplicates, so no new alert would appear. Never use seed 42
in the rehearsal.

### 4. Edge without the cloud: disconnection and buffering (2.5 min)

T3: cut both RSUs from AWS (simulated loss of the uplink):

```bash
curl -X POST "http://$RSU1:8080/admin/uplink?up=false"
curl -X POST "http://$RSU2:8080/admin/uplink?up=false"
```

T1, a new run (new seed, so new event ids; `--linger 60` keeps the vehicles listening afterwards):

```bash
python -m simulator --transport mqtt --rsu1 $RSU1:1883 --rsu2 $RSU2:1883 --time-scale 5 --seed 7 --duration 120 --linger 60
```

- T2: `uplink=DOWN`, `buf` grows on both RSUs, `fwd` and the service `stored` stay still. Nothing is lost: the RSU keeps
  the events in its buffer (critical first) and retries with exponential backoff.
- T1: the crash at model second 60 (12 s): the **local alerts still arrive**. They never needed AWS.
- After the simulator finished sending (24 s), restore the uplink:

```bash
curl -X POST "http://$RSU1:8080/admin/uplink?up=true"
curl -X POST "http://$RSU2:8080/admin/uplink?up=true"
```

- T2: `buf` drops to 0, `fwd` and `stored` jump: the backlog was flushed, critical events first. T1: the cloud
  `sudden_braking` alert for that brake arrives now, late but not lost (the vehicles are still listening).

Always end this part with both uplinks `up` (T2 shows `uplink=up`).

### 5. Experiments (2 min)

Show the two tables (CSV opened in the editor, or the report figure):

- **Experiment 1, delivery anomalies (loss 0/10/30 %)**: columns `dropped_injected`, `rsu_accepted`, `edge_lost`,
  `critical_sent`/`critical_stored`/`lost`, `p95_ms`, `consistent`. Message: the injected loss reduces what is sent;
  everything the RSU accepted reached DynamoDB exactly once, one cloud alert per hard brake; p95 latency per level.
- **Experiment 2, load increase (rate x1/x3/x9)**: `edge_msgs_per_s` grows with the rate while `cloud_events_per_s`
  grows much less (aggregation at the edge protects the cloud); p95, queue depth, error rate, CPU per container.

Optional live (only if there are 4 spare minutes and the system is idle):
`python infra/scripts/experiments.py delivery --factor drop --levels 0.3 --duration 120`.

### 6. Questions

`DEFENSE_GUIDE.md` has the likely questions. Useful live commands: `curl http://$RSU1:8080/stats` (all counters),
`curl http://$SVC:8080/report`.

## Fallback procedures

| Problem during the demo | What to do |
|---|---|
| Lab credentials expired / lab stopped | Start Lab, new credentials, `python infra/aws/bootstrap.py` (new IPs), re-export `RSU1/RSU2/SVC`; containers come back by themselves in ~1 min |
| One RSU or the service does not answer | `bash infra/scripts/deploy.sh <tag> rsu` (or `service`) with the last tag; meanwhile continue with the other RSU |
| No cloud alert (local alerts fine) | T2: service `sns_err`? RSU `confirmed`? Show the local path, explain the cloud path with the dashboard/DynamoDB data from the rehearsal run, fix after the demo |
| Cannot reach port 1883 from the room's network (firewall) | Use a phone hotspot. If impossible: run the simulator against SQS directly (`--transport sqs`, the D1 path) to show the cloud part, and the local stack below for the edge part |
| AWS completely unavailable | **Local stack** (same images, AWS emulated by moto): see below |

Local stack (Docker Desktop on the laptop, ~1 minute):

```bash
docker compose -f docker-compose.local.yml up -d
python infra/scripts/watch_stats.py --local                        # T2
python -m simulator --transport mqtt --rsu1 localhost:1883 --rsu2 localhost:1884 --time-scale 3 --seed 42   # T1
# dashboard: http://localhost:8090 ; uplink switch: curl -X POST "http://localhost:8080/admin/uplink?up=false" (rsu-2: 8081)
docker compose -f docker-compose.local.yml down                    # afterwards
```

Say clearly that it is the local emulation, and show the AWS results (experiment CSVs, CI run, screenshots of the
Console taken during the rehearsal). Taking those screenshots during step 4 of the preparation is a good insurance.
