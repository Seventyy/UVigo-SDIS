# AWS deployment guide (from an empty Learner Lab account)

This guide deploys the complete system: SQS + dead-letter queue, SNS topic, three DynamoDB tables, two ECR
repositories, security groups and three EC2 instances (`v2x-service`, `rsu-1`, `rsu-2`), the containers on them
(through GitHub Actions or by hand) and the simulator on your laptop. Follow it top to bottom the first time.
Part 10 is the short checklist for every later lab session.

Every step says **where** to run it:

- **[Local]** a terminal on your laptop, in the repository root. On Windows use **Git Bash** (installed with Git for
  Windows): every command in this guide is bash. Use `python` (on macOS/Linux it may be `python3`).
- **[Console]** the AWS Management Console in the browser (opened from AWS Academy).
- **[GitHub]** the repository page on github.com.
- **[EC2]** a shell on an instance (only for troubleshooting, through Session Manager in the browser).

Placeholders: `<rsu1-ip>`, `<rsu2-ip>`, `<service-ip>` are the public IPs printed by the bootstrap; `<tag>` is an image
tag (normally the full commit SHA). Never paste credentials into files of the repository.

---

## Part 0. Get the integrated code into your repository  [Local]

The integrated `main` (Jan's branch + Jaime's branch + the Deliverable 2 completion) is delivered as a Git bundle,
`V2X-integrated.bundle`. It builds on top of the current `origin/main`, so pushing it is a fast-forward.

```bash
git clone V2X-integrated.bundle UVigo-SDIS-final        # new folder, branch main checked out
cd UVigo-SDIS-final
git remote set-url origin https://github.com/Seventyy/UVigo-SDIS.git
git fetch origin
git log --oneline origin/main..main                      # the merge and the new commits, nothing else
git push origin main                                     # do this only after Part 4 (secrets), see below
```

Expected: `git log` shows the merge of `development_jaime` and 4-5 commits on top; `git push` says
`10c8f29..<sha>  main -> main`. If the push is rejected as non-fast-forward, someone pushed to `main` meanwhile:
stop and merge by hand.

Use this fresh clone, not your old working copy: the old one has `.github/workflows/` deleted locally (uncommitted)
and Windows line endings. The repository now has a `.gitattributes` that keeps LF endings for scripts.

---

## Part 1. Software on your laptop  [Local]

| Tool | Version | Check | Needed for |
|---|---|---|---|
| Git (+ Git Bash on Windows) | any recent | `git --version` | code, bash scripts |
| Python | 3.10-3.12 | `python --version` | bootstrap, simulator, experiments |
| AWS CLI | v2 | `aws --version` (`aws-cli/2.x`) | credentials check, deployment script, verification |
| Docker Desktop | any recent | `docker version` | only for the local stack (`docker-compose.local.yml`) and manual image builds |
| curl | any | `curl --version` | checks (included in Git Bash) |

Install the Python packages from the repository root:

```bash
python -m pip install -r simulator/requirements.txt       # boto3, PyYAML, paho-mqtt
```

AWS CLI v2: Windows/macOS installers at https://aws.amazon.com/cli/ ; Linux: the official zip installer.
If `aws --version` shows `aws-cli/1.x`, uninstall it and install v2.

---

## Part 2. Start the lab and configure credentials

### 2.1 Start Learner Lab  [Console]

1. AWS Academy -> your course -> Modules -> **Launch AWS Academy Learner Lab**.
2. Press **Start Lab**. Wait until the dot next to "AWS" turns **green** (1-3 minutes).
3. The session lasts 4 hours (the timer at the top). When it ends, EC2 instances are **stopped** (not deleted) and
   the credentials expire. Everything else (queues, tables, topic, repositories) stays.

### 2.2 Copy the credentials  [Console] -> [Local]

1. In the lab page press **AWS Details**, then **Show** next to "AWS CLI".
2. Copy the whole `[default]` block (three lines: `aws_access_key_id`, `aws_secret_access_key`, `aws_session_token`).
3. Paste it into the credentials file, replacing any old `[default]` block:
   - Windows: `C:\Users\<you>\.aws\credentials`; macOS/Linux: `~/.aws/credentials`.
   - In Git Bash: `mkdir -p ~/.aws && notepad ~/.aws/credentials` (or any editor).
4. Set the region once:

```bash
aws configure set region us-east-1
aws configure set output json
```

### 2.3 Verify  [Local]

```bash
aws sts get-caller-identity
```

Expected:

```json
{ "UserId": "AROA...:user1234567=...", "Account": "123456789012", "Arn": "arn:aws:sts::123456789012:assumed-role/voclabs/user1234567=..." }
```

If it fails: `ExpiredToken` -> copy the credentials again (they change at every Start Lab);
`InvalidClientTokenId` -> the block was pasted incompletely (all three lines are needed); `Unable to locate
credentials` -> wrong file path or the block is not called `[default]`. Also check that no old
`AWS_ACCESS_KEY_ID`/`AWS_SESSION_TOKEN` environment variables override the file (`env | grep AWS_`).

Region and names used everywhere: `us-east-1`; SQS `v2x-events`; SNS `v2x-alerts`; ECR `v2x-service` and
`v2x-rsu`; DynamoDB `v2x-events`, `v2x-windows`, `v2x-alerts`.

---

## Part 3. Create all AWS resources (bootstrap)  [Local]

```bash
python infra/aws/bootstrap.py
```

The script is **idempotent**: it creates what is missing, keeps what exists, starts stopped instances, and prints the
current public IPs. Run it again at any time (and at the start of every lab session). It takes 1-3 minutes.

Expected output (IDs and IPs differ):

```text
AWS account 123456789012, region us-east-1

  SQS   v2x-events (standard, visibility 30 s, long polling 20 s, retention 4 days; dead-letter queue v2x-events-dlq after 5 receives)
  DDB   v2x-events
  DDB   v2x-windows
  DDB   v2x-alerts
  SNS   v2x-alerts
  ECR   v2x-service
  ECR   v2x-rsu
  SG    v2x-service-sg (tcp 8080)
  SG    v2x-rsu-sg (tcp 1883, 8080)
  EC2   v2x-service: created i-0abc... (Docker is installed by user data in the first ~2 minutes)
  EC2   rsu-1: created i-0def... (Docker is installed by user data in the first ~2 minutes)
  EC2   rsu-2: created i-0123... (Docker is installed by user data in the first ~2 minutes)

=== SUMMARY ===
SQS queue : https://sqs.us-east-1.amazonaws.com/123456789012/v2x-events
SNS topic : arn:aws:sns:us-east-1:123456789012:v2x-alerts
v2x-service  i-0abc...  public IP: 3.80.1.10
rsu-1        i-0def...  public IP: 3.80.1.11
rsu-2        i-0123...  public IP: 3.80.1.12

Service dashboard : http://3.80.1.10:8080
RSU stats        : http://3.80.1.11:8080/stats   http://3.80.1.12:8080/stats
Simulator flags  : --transport mqtt --rsu1 3.80.1.11:1883 --rsu2 3.80.1.12:1883
(the IPs change after every stop/start: run this script again to see them)
Containers start only after a deployment: CI on a push to main, or bash infra/scripts/deploy.sh <tag>
```

Write the three IPs down. Options: `--instance-type t3.small` (default), `--mqtt-cidr <your-ip>/32` (allow MQTT only
from your laptop; default: from anywhere).

### 3.1 What the bootstrap creates (and why)

| Resource | Name | Configuration |
|---|---|---|
| SQS dead-letter queue | `v2x-events-dlq` | standard, retention 14 days |
| SQS queue | `v2x-events` | standard; visibility timeout 30 s; long polling 20 s; retention 4 days; redrive to the DLQ after 5 receives (justified in `docs/DESIGN.md` section 2) |
| DynamoDB table | `v2x-events` | key `event_id` (S); on-demand; TTL on `expire_at` (24 h) |
| DynamoDB table | `v2x-windows` | key `segment_id` (S) + `window_start` (N, 10 s windows); on-demand; TTL on `expire_at` |
| DynamoDB table | `v2x-alerts` | key `alert_id` (S); on-demand; no TTL |
| SNS topic | `v2x-alerts` | standard. **No subscriptions are created here**: each RSU subscribes itself when its container starts |
| ECR repositories | `v2x-service`, `v2x-rsu` | private, images tagged with the commit SHA |
| Security group | `v2x-service-sg` | inbound TCP 8080 from 0.0.0.0/0 (dashboard, REST API) |
| Security group | `v2x-rsu-sg` | inbound TCP 1883 (MQTT, vehicles) and 8080 (SNS -> `/sns`, `/stats`) from 0.0.0.0/0 |
| EC2 instance | `v2x-service` | Amazon Linux 2023 (latest, from the public SSM parameter), t3.small, default VPC, public IP, `LabInstanceProfile`, IMDSv2 with hop limit 2; tags `Name=v2x-service`, `Role=v2x-service` |
| EC2 instances | `rsu-1`, `rsu-2` | same, security group `v2x-rsu-sg`; tags `Name=rsu-N`, `Role=rsu`, `RsuId=rsu-N` |

User data of every instance (`infra/aws/userdata-service.sh`, `infra/aws/userdata-rsu.sh`) installs Docker, enables
it at boot and writes `/opt/v2x/deploy.sh <tag>`: log in to ECR, pull the image `<tag>`, replace the container
(`--restart unless-stopped`), wait for `/health`. The RSU user data also writes `/opt/v2x/rsu.env` with its RSU id.

### 3.2 IAM and permissions (Learner Lab)

Learner Lab does not let you create IAM roles. Everything uses what the lab provides:

- **Your laptop and CI** use the lab session credentials (role `voclabs`), which can create all the resources above
  and use SSM Run Command.
- **The instances** use the instance profile `LabInstanceProfile` (role `LabRole`). The containers get these
  credentials from the instance metadata (that is why the hop limit is 2): `sqs:SendMessage*`,
  `sqs:ReceiveMessage`/`DeleteMessage`, `dynamodb:*Item`/`TransactWriteItems`/`Scan`, `sns:CreateTopic`/
  `Publish`/`Subscribe`/`ListSubscriptionsByTopic`/`Unsubscribe`, `ecr:GetAuthorizationToken` + pull, and the SSM
  agent permissions. No access keys are stored on the instances or in the images.

### 3.3 If the bootstrap fails

| Message | Cause and fix |
|---|---|
| `AWS credentials missing or expired` | Part 2 again (fresh credentials) |
| `Invalid IAM Instance Profile name` | you are not in Learner Lab or not in `us-east-1`; check `aws configure get region` |
| `VcpuLimitExceeded` / instance limit | other instances are running in your lab: terminate the ones you do not need (Console -> EC2) |
| `UnauthorizedOperation` on an instance type | use `--instance-type t3.small` or `t2.small` |
| hangs at the end | it waits for the instances to be running; give it 3 minutes; then run it again |

### 3.4 Verify  [Local]

```bash
aws ssm describe-instance-information --query "InstanceInformationList[].[InstanceId,PingStatus]" --output table
```

Expected after 2-3 minutes: the three instance ids with `Online`. If an instance is missing after 5 minutes it cannot
receive deployments through SSM: check it has the `LabInstanceProfile` (Console -> EC2 -> instance -> Security tab).
In the Console you can also see: SQS (2 queues), SNS (1 topic, 0 subscriptions for now), DynamoDB (3 tables),
ECR (2 empty repositories), EC2 (3 running instances).

---

## Part 4. Configure GitHub Actions  [GitHub]

Repository -> **Settings** -> **Secrets and variables** -> **Actions**:

| Kind | Name | Value |
|---|---|---|
| Secret | `AWS_ACCESS_KEY_ID` | from the lab `[default]` block |
| Secret | `AWS_SECRET_ACCESS_KEY` | idem |
| Secret | `AWS_SESSION_TOKEN` | idem (the long one) |
| Variable | `AWS_REGION` | `us-east-1` (optional: it is the default) |
| Variable | `ECR_REPOSITORY` | `v2x-service` (only used by the manual workflows `aws-check.yml`, `ecr-smoke.yml`) |

The three secrets expire with every lab session: **update them every time you press Start Lab**, before pushing.

Also check **Settings -> Actions -> General**: "Allow all actions" (the workflow uses `actions/checkout`,
`actions/setup-python`, `aws-actions/configure-aws-credentials`, `aws-actions/amazon-ecr-login`).

What the workflow `.github/workflows/ci.yml` does:

| Job | When | Steps |
|---|---|---|
| `tests` | every push / PR | install `requirements-dev.txt`, `pytest -q` (unit + contract tests, bootstrap against a simulated AWS) |
| `e2e` | every push / PR | Mosquitto + moto, `tests/integration` (whole event and alert path on the runner); informative, nothing waits for it |
| `images` | after `tests` | build `v2x-rsu` and `v2x-service`; on `main` or a tag: log in to ECR, push both as `<registry>/<repo>:<commit SHA>` (and `:<tag name>` for Git tags) |
| `deploy` | after `images`, push to `main` only | `bash infra/scripts/deploy.sh <commit SHA> all`: SSM Run Command `/opt/v2x/deploy.sh <SHA>` on `Role=v2x-service` and on `Role=rsu` (both RSUs), waits and prints the result of each instance |

---

## Part 5. Deploy the containers

### 5.1 Through CI (normal way)  [Local] + [GitHub]

The instances need about 2 minutes after the bootstrap to finish their user data. Then:

```bash
git push origin main            # from Part 0 (or any later commit)
```

[GitHub] -> **Actions** -> the run for your commit. Expected: `Tests` green, `Build (and publish) images` green, `Deploy
to EC2 (SSM)` green with, in its log:

```text
==> Role=v2x-service: deploying tag 1a2b3c... to i-0abc...
{"ok":true}
    i-0abc...: Success
==> Role=rsu: deploying tag 1a2b3c... to i-0def... i-0123...
{"ok":true}
    i-0def...: Success
{"ok":true}
    i-0123...: Success
```

To redeploy without a new commit: Actions -> V2X CI/CD -> **Run workflow** on `main` (it builds, pushes and deploys).

### 5.2 By hand (fallback if CI is not available)  [Local]

Needs Docker Desktop running and the AWS CLI configured (Part 2):

```bash
bash infra/scripts/build_push.sh            # builds both images for linux/amd64, pushes them; prints the tag
bash infra/scripts/deploy.sh <tag>          # the tag printed above, e.g. manual-1a2b3c4
```

`deploy.sh <tag> service` or `deploy.sh <tag> rsu` deploys only one role. Any tag that exists in ECR works, e.g. the
SHA of an earlier CI run: `aws ecr list-images --repository-name v2x-rsu --query "imageIds[].imageTag"`.

### 5.3 If the deployment fails

| Symptom | Cause and fix |
|---|---|
| `no running instance with tag Role=...` | lab stopped, or bootstrap not run: Part 2 + Part 3 |
| `user data not finished yet: wait 2 min` | Docker is still being installed: wait, run again |
| `InvalidInstanceId` / `Undeliverable` | the SSM agent is not online yet (3.4); wait or reboot the instance from the Console |
| `manifest unknown` / `not found` in `docker pull` | that tag is not in ECR: the `images` job failed or used another SHA; check Console -> ECR |
| `health check failed` + container log | the container starts and dies: read the log lines printed after it (e.g. a missing queue -> run the bootstrap) |
| CI: `The security token included in the request is expired` | update the three GitHub secrets (Part 4), re-run the workflow |
| CI `tests` red | run `python -m pytest -q` locally, fix, push again |

---

## Part 6. Verify the deployment  [Local]

```bash
python infra/scripts/watch_stats.py --once
```

Expected (addresses looked up from the EC2 tags):

```text
rsu-1 3.80.1.11  rsu-2 3.80.1.12  v2x-service 3.80.1.10  (dashboard http://3.80.1.10:8080)
12:00:00 | rsu-1: recv=0 dup=0 inv=0 fwd=0 buf=0 local=0 cloud_in=0 relayed=0 uplink=up | rsu-2: ... | service: recv=0 stored=0 ... queue=0
rsu-1 SNS endpoint: http://3.80.1.11:8080/sns?rsu=rsu-1 confirmed=True
rsu-2 SNS endpoint: http://3.80.1.12:8080/sns?rsu=rsu-2 confirmed=True
```

Individually:

```bash
curl http://<service-ip>:8080/health                 # {"ok":true}
curl http://<rsu1-ip>:8080/health                    # {"ok":true}
curl http://<rsu1-ip>:8080/stats                     # counters, "sns_endpoint": "http://<rsu1-ip>:8080/sns?rsu=rsu-1", "sns_confirmed": true
TOPIC=$(aws sns create-topic --name v2x-alerts --query TopicArn --output text)
aws sns list-subscriptions-by-topic --topic-arn "$TOPIC" --query "Subscriptions[].[Endpoint,SubscriptionArn]" --output table
```

The last command must show one row per RSU, `http://<ip>:8080/sns?rsu=rsu-N`, with a full ARN (not
`PendingConfirmation`). Open the dashboard `http://<service-ip>:8080` in the browser.

### 6.1 How the SNS endpoints are configured (no manual step)

When an RSU container starts it reads its public IP from the instance metadata, calls `sns:Subscribe` on
`v2x-alerts` with protocol `http` and endpoint `http://<public-ip>:8080/sns?rsu=<id>`, answers the
`SubscriptionConfirmation` request that SNS sends to that endpoint by visiting its `SubscribeURL`, and removes its own
older subscriptions (previous IPs). Port 8080 must be reachable from the Internet (security group `v2x-rsu-sg`).

**HTTP instead of HTTPS:** SNS delivers to HTTPS endpoints only if they present a certificate from a public CA, which
an instance with a changing public IP and no domain does not have in Learner Lab. The course staff confirmed by
e-mail that HTTP is accepted (recorded in `docs/CONTRACTS.md` and `docs/DESIGN.md`). If HTTPS is ever required, put
a TLS reverse proxy with a public certificate in front of port 8080 and start the RSU with
`-e SNS_ENDPOINT=https://<your-host>/sns?rsu=<id>` (the protocol follows the URL); this variant has not been tested.

If `sns_confirmed` stays `false` for more than a minute: port 8080 not open, or the container cannot reach
`sns.us-east-1.amazonaws.com` (it needs outbound Internet, which the default VPC has). See Part 9.

---

## Part 7. Run the simulator and check both paths end to end  [Local]

Terminal 1:

```bash
python infra/scripts/watch_stats.py
```

Terminal 2 (IPs from the bootstrap summary):

```bash
python -m simulator --scenario simulator/scenarios/accident.yaml --transport mqtt \
  --rsu1 <rsu1-ip>:1883 --rsu2 <rsu2-ip>:1883 --time-scale 3 --seed 42
```

What happens (accident scenario, 5 vehicles, 300 s of model time = 100 s at `--time-scale 3`):

- `[mqtt] connected to rsu-1` / `rsu-2`: one MQTT connection per RSU. Each event goes to the RSU in its
  `location.rsu_id`; vehicles change RSU as they drive around the ring.
- After ~20 s (model t = 60 s) `veh-0002` crashes and `veh-0001` brakes hard. The simulator prints, within ~1 s:

```text
[alert] rsu-2 -> veh-0002,veh-0003,... | rsu local_crash sev=3: Crash by veh-0002 on S06 (local)
[alert] rsu-1 -> veh-0001,... | rsu local_hard_braking sev=2: Hard braking by veh-0001 on S05 (local)
[alert] rsu-1 -> veh-0001,... | cloud sudden_braking sev=2: Sudden braking by veh-0001 on S05
[alert] rsu-2 -> veh-0002,... | cloud sudden_braking sev=2: Sudden braking by veh-0001 on S05
```

  (`origin rsu` = local alert from the edge; `origin cloud` = alert from V2X-SERVICE through SNS, relayed by both RSUs
  because its severity is 2). Exact segments may vary slightly.
- In terminal 1: `recv` grows on both RSUs, `fwd` grows much slower (positions are aggregated), `local` and
  `cloud_in`/`relayed` become 1, the service `stored` and `alerts` grow, `queue` stays near 0.
- At the end the simulator prints a JSON summary with `"mqtt": {"published": ..., "alerts_received": ...}` and writes
  `runs/<run_id>/alerts_received.jsonl`.

Check the persistence:

```bash
aws dynamodb scan --table-name v2x-events --select COUNT                       # number of stored events
aws dynamodb scan --table-name v2x-alerts --max-items 3 --output json          # the sudden_braking alert(s)
aws sqs get-queue-attributes --queue-url $(aws sqs get-queue-url --queue-name v2x-events --query QueueUrl --output text) \
  --attribute-names ApproximateNumberOfMessages ApproximateNumberOfMessagesNotVisible
curl http://<service-ip>:8080/alerts
```

Note: running the simulator again with the **same seed** produces the same event ids, which the RSUs and the service
correctly discard as duplicates. Use another `--seed` for a fresh run (or wait: the RSU forgets ids after 10 000 more).

---

## Part 8. Experiments  [Local]

Full description and column meanings in `docs/EXPERIMENTS.md`. With the system deployed and idle:

```bash
python infra/scripts/experiments.py delivery --factor drop       # Exp. 1: loss 0 / 10 / 30 %   (~4 min)
python infra/scripts/experiments.py load --factor rate           # Exp. 2: rate x1 / x3 / x9    (~4 min)
python infra/scripts/experiments.py failure                      # optional: V2X-SERVICE down 60 s (~3 min)
```

Each prints a Markdown table and writes `results/<name>-<timestamp>.csv` plus the queue depth over time of every run.
Commit the CSV files you use in the report. Add `--repeats 3` for repetitions.

---

## Part 9. Troubleshooting

| Symptom | Check | Fix |
|---|---|---|
| Simulator: `ConnectionRefusedError` / timeout on 1883 | `curl http://<rsu-ip>:8080/health` | RSU container not deployed (Part 5) or wrong IP (IPs change after a restart: run the bootstrap) |
| RSU `recv` grows but service `stored` does not | RSU `/stats`: `buf` grows, `uplink=DOWN`? | `curl -X POST "http://<rsu-ip>:8080/admin/uplink?up=true"`; otherwise read the RSU log (below): SQS errors |
| `stored` grows but no cloud alert | service `/report`: `alerts`, `sns_ok`, `sns_err` | `sns_err` > 0: the service cannot publish (log); `sns_ok` > 0 but RSU `cloud_in`=0: subscriptions (Part 6) |
| `sns_confirmed=False` | `aws sns list-subscriptions-by-topic ...` | port 8080 open in `v2x-rsu-sg`? restart the RSU: `bash infra/scripts/deploy.sh <tag> rsu` |
| Dashboard does not load | `curl http://<service-ip>:8080/health` | 503 = the consumer has not polled SQS for 60 s (queue missing? log); no answer = container not running (Part 5) |
| Alerts reach only one RSU's vehicles | the alert's severity | by design: severity 1 cloud alerts are relayed only by the RSU of their zone (`alerts_filtered` on the other) |
| Everything stopped after a break | the lab session ended | Part 10 |
| Messages in the DLQ | Console -> SQS -> `v2x-events-dlq` -> Send and receive messages -> Poll | messages that failed 5 times; read the service log for the error |

**Container logs.** [Console] EC2 -> select the instance -> **Connect** -> **Session Manager** -> Connect. Then [EC2]:

```bash
sudo docker ps                                 # v2x-rsu or v2x-service, status Up
sudo docker logs --tail 50 -f v2x-rsu          # or v2x-service
cat /opt/v2x/rsu.env                           # RSU id of this instance
sudo /opt/v2x/deploy.sh <tag>                  # redeploy by hand on this instance
```

Without the browser [Local]: `aws ssm send-command --document-name AWS-RunShellScript --targets Key=tag:Name,Values=rsu-1
--parameters 'commands=["docker logs --tail 30 v2x-rsu"]' --query Command.CommandId --output text`, then
`aws ssm get-command-invocation --command-id <id> --instance-id <instance id> --query StandardOutputContent --output text`.

---

## Part 10. Every new lab session (checklist)

1. [Console] Start Lab, wait for green.
2. [Local] New `[default]` block into `~/.aws/credentials`; `aws sts get-caller-identity`.
3. [GitHub] Update the three secrets (only if you will push / run CI in this session).
4. [Local] `python infra/aws/bootstrap.py` -> starts the stopped instances and prints the **new IPs**.
5. Wait ~1 minute: Docker starts the containers again by itself (`--restart unless-stopped`), and each RSU subscribes
   to SNS with its new IP and removes the old subscription.
6. [Local] `python infra/scripts/watch_stats.py --once` -> all three answer, both `confirmed=True`.
   If not: `bash infra/scripts/deploy.sh <last tag>` (the last SHA pushed by CI, e.g. `git rev-parse HEAD` if CI ran
   for it).

---

## Part 11. Clean up

**Between sessions** nothing is needed: ending the lab stops the instances. On-demand DynamoDB, SQS, SNS and ECR cost
practically nothing at this volume, so you can keep them until the assessment is over.

**After the assessment** (deletes everything; irreversible) [Local]:

```bash
IDS=$(aws ec2 describe-instances --filters "Name=tag:Name,Values=v2x-service,rsu-1,rsu-2" \
      "Name=instance-state-name,Values=pending,running,stopping,stopped" --query "Reservations[].Instances[].InstanceId" --output text)
aws ec2 terminate-instances --instance-ids $IDS && aws ec2 wait instance-terminated --instance-ids $IDS
for sg in v2x-service-sg v2x-rsu-sg; do
  aws ec2 delete-security-group --group-id $(aws ec2 describe-security-groups --filters Name=group-name,Values=$sg --query "SecurityGroups[0].GroupId" --output text)
done
for t in v2x-events v2x-windows v2x-alerts; do aws dynamodb delete-table --table-name $t; done
for q in v2x-events v2x-events-dlq; do aws sqs delete-queue --queue-url $(aws sqs get-queue-url --queue-name $q --query QueueUrl --output text); done
aws sns delete-topic --topic-arn $(aws sns create-topic --name v2x-alerts --query TopicArn --output text)
for r in v2x-service v2x-rsu; do aws ecr delete-repository --repository-name $r --force; done
```

Alternatively, AWS Academy's **Reset** button wipes the whole lab account.
