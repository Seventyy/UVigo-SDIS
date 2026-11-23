# V2X Distributed Monitoring

Simulated vehicles send safety messages to roadside units (RSUs) over MQTT. The RSUs process them at the edge,
raise time-critical local alerts and forward selected events to the cloud through SQS. A service on EC2 stores them
in DynamoDB and raises cloud-level alerts, which SNS distributes back to both RSUs and from there to the vehicles.
Master in Telecommunication Engineering, Distributed Systems, AWS Academy Learner Lab (`us-east-1`).

## Architecture

```mermaid
flowchart LR
  subgraph L["Laptop: simulator, 5 vehicles"]
    V1["vehicles in S00-S05"]
    V2["vehicles in S06-S11"]
  end
  V1 -- "MQTT QoS 1<br/>v2x/rsu-1/up" --> R1["RSU 1<br/>Mosquitto + app<br/>Docker on EC2"]
  V2 -- "MQTT QoS 1<br/>v2x/rsu-2/up" --> R2["RSU 2<br/>Mosquitto + app<br/>Docker on EC2"]
  R1 -- "selected events" --> Q[("SQS v2x-events<br/>+ dead-letter queue")]
  R2 -- "selected events" --> Q
  Q --> S["V2X-SERVICE<br/>Docker on EC2<br/>dashboard :8080"]
  S --> D[("DynamoDB<br/>events, windows, alerts")]
  S -- "alert" --> N["SNS v2x-alerts"]
  N -- "HTTP POST /sns" --> R1
  N -- "HTTP POST /sns" --> R2
  R1 -- "MQTT v2x/rsu-1/alerts<br/>(cloud + local alerts)" --> V1
  R2 -- "MQTT v2x/rsu-2/alerts" --> V2
  G["GitHub Actions"] --> E[("ECR<br/>v2x-rsu, v2x-service")] --> S
  E --> R1
  E --> R2
```

- **Event path:** vehicle -> RSU (MQTT) -> SQS -> V2X-SERVICE -> DynamoDB. Durable and decoupled.
- **Alert path:** V2X-SERVICE -> SNS -> both RSUs (HTTP) -> vehicles (MQTT), separate from the event path so an
  urgent alert never waits behind telemetry. Each RSU also raises **local alerts** (crash, hard braking) itself,
  in milliseconds and without the cloud.
- **DevOps path:** GitHub Actions tests, builds both images, pushes them to ECR tagged with the commit SHA and deploys
  them to the EC2 instances through SSM (`/opt/v2x/deploy.sh <tag>` on every instance with tag `Role=v2x-service`
  or `Role=rsu`). Delivery strategy: **ECR**.

## Components

| Component | Where | What it does |
|---|---|---|
| Vehicle simulator | `simulator/` | 5 vehicles (IDM traffic) on a 12-segment ring road split into two RSU zones; position, brake, crash, hazard, emergency events; configurable rate; injection of loss, duplication, delay, reordering, bursts; MQTT transport, logs the alerts each vehicle receives |
| RSU | `services/rsu/` | Mosquitto + FastAPI app in one container: validation, deduplication, density aggregation, local alerts, buffered uplink to SQS with retry, SNS endpoint, relay of cloud alerts, `/stats`, uplink switch for experiments |
| V2X-SERVICE | `services/v2x-service/` | SQS consumer, idempotent DynamoDB writes, sudden-braking alert published to SNS, dashboard and REST API |
| Contracts and schemas | `docs/CONTRACTS.md`, `schema/` | topics, message formats, identifiers, configuration (source of truth) |
| Infrastructure | `infra/aws/bootstrap.py`, `infra/aws/userdata-*.sh` | creates every AWS resource (idempotent) |
| Deployment | `.github/workflows/ci.yml`, `infra/scripts/deploy.sh`, `infra/scripts/build_push.sh` | CI/CD and the manual equivalent |
| Experiments | `infra/scripts/experiments.py`, `infra/scripts/v2xlab.py` | delivery anomalies, load increase, component failure |
| Local stack | `docker-compose.local.yml` | everything on one laptop with AWS emulated by moto |

## Documentation

| Document | For |
|---|---|
| [`AWS_DEPLOYMENT_GUIDE.md`](AWS_DEPLOYMENT_GUIDE.md) | deploying everything from an empty Learner Lab account, step by step |
| [`DEMO_GUIDE.md`](DEMO_GUIDE.md) | the 8-12 minute live demonstration, with fallback |
| [`DEFENSE_GUIDE.md`](DEFENSE_GUIDE.md) | how the code works and likely questions (private study notes) |
| [`docs/CONTRACTS.md`](docs/CONTRACTS.md) | interfaces between components |
| [`docs/DESIGN.md`](docs/DESIGN.md) | schemas, SQS/SNS configuration and why, retries, idempotency, edge processing, limitations |
| [`docs/EXPERIMENTS.md`](docs/EXPERIMENTS.md) | how to run the experiments and read their tables |
| [`docs/RESULTS.md`](docs/RESULTS.md) | measured results (Deliverable 1 path, 14-15 November) |

## Structure

```text
.github/workflows/    ci.yml (CI/CD), aws-check.yml, ecr-smoke.yml (manual checks)
simulator/            simulator, scenarios, transports (see simulator/README.md)
services/rsu/         rsu_core.py (logic), rsu_app.py (MQTT/SQS/SNS/HTTP), mosquitto.conf, Dockerfile, feed_rsu.py
services/v2x-service/ app.py, alerts.py, dashboard.html, Dockerfile
schema/               v2x-event.schema.json, v2x-alert.schema.json
infra/aws/            bootstrap.py (all AWS resources), userdata-service.sh, userdata-rsu.sh
infra/scripts/        deploy.sh, build_push.sh, experiments.py, v2xlab.py, metrics.py, queue_depth.py, send_test_event.py
infra/local/          init script of the local stack
tests/                unit/, contract/, integration/ (end-to-end with Mosquitto + moto)
docs/                 CONTRACTS.md, DESIGN.md, EXPERIMENTS.md, RESULTS.md
results/              experiment tables (CSV)
dev/                  mosquitto.conf for a bare local broker
```

## Quick start

```bash
# tests (unit + contract); the end-to-end test needs the mosquitto binary
pip install -r requirements-dev.txt -r services/v2x-service/requirements.txt
python -m pytest -q
V2X_E2E=1 python -m pytest -q tests/integration

# whole system on the laptop, no AWS (Docker)
docker compose -f docker-compose.local.yml up --build -d
python -m simulator --transport mqtt --rsu1 localhost:1883 --rsu2 localhost:1884 --time-scale 5

# on AWS: see AWS_DEPLOYMENT_GUIDE.md
python infra/aws/bootstrap.py
python -m simulator --transport mqtt --rsu1 <rsu-1 ip>:1883 --rsu2 <rsu-2 ip>:1883
```

## CI/CD configuration

Repository secrets `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` (Learner Lab credentials, they
expire with every session: update them before pushing) and optional variable `AWS_REGION = us-east-1`. The manual
workflows `aws-check.yml` and `ecr-smoke.yml` also use the variable `ECR_REPOSITORY = v2x-service`.
