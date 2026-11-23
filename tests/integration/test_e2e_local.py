"""End-to-end test of the complete event and alert paths on one machine, with AWS emulated by moto:

  simulator --MQTT--> Mosquitto x2 --> RSU apps x2 --SQS--> V2X-SERVICE --> DynamoDB
  simulator <--MQTT-- RSU apps <--HTTP POST /sns-- SNS <-- V2X-SERVICE         (cloud alerts)
  simulator <--MQTT-- RSU apps                                                 (local alerts)

Also checks the RSU uplink buffer: rsu-2's uplink is switched off during the run and restored afterwards.
Opt-in (it starts real processes):  V2X_E2E=1 pytest -q tests/integration
Needs the `mosquitto` binary and `pip install -r requirements-dev.txt -r services/v2x-service/requirements.txt`.
"""
import json
import os
import shutil
import socket
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import pytest

if os.environ.get("V2X_E2E") != "1":
    pytest.skip("set V2X_E2E=1 to run the end-to-end test", allow_module_level=True)
if not shutil.which("mosquitto"):
    pytest.skip("mosquitto binary not installed", allow_module_level=True)
moto_server = pytest.importorskip("moto.server")
boto3 = pytest.importorskip("boto3")

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "infra" / "aws"))
import bootstrap  # noqa: E402  (reuse the real resource definitions)


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def get_json(url):
    with urllib.request.urlopen(url, timeout=3) as r:
        return json.load(r)


def wait_for(predicate, timeout=30, step=0.5):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if predicate():
                return True
        except Exception:
            pass
        time.sleep(step)
    return False


@pytest.fixture(scope="module")
def system(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("e2e")
    aws_port = free_port()
    server = moto_server.ThreadedMotoServer(ip_address="127.0.0.1", port=aws_port)
    server.start()
    env = {k: v for k, v in os.environ.items() if not k.startswith("AWS_")}
    env.update(AWS_ACCESS_KEY_ID="testing", AWS_SECRET_ACCESS_KEY="testing", AWS_DEFAULT_REGION="us-east-1",
               AWS_ENDPOINT_URL=f"http://127.0.0.1:{aws_port}", PYTHONUNBUFFERED="1")
    clients = {name: boto3.client(name, region_name="us-east-1", endpoint_url=env["AWS_ENDPOINT_URL"],
                                  aws_access_key_id="testing", aws_secret_access_key="testing")
               for name in ("sqs", "dynamodb", "sns")}
    bootstrap.say = lambda msg: None
    bootstrap.ensure_queues(clients["sqs"])
    bootstrap.ensure_tables(clients["dynamodb"])
    bootstrap.ensure_topic(clients["sns"])

    procs, rsus = [], {}

    def start(cmd, name, cwd, extra_env):
        log = open(tmp / f"{name}.log", "w")
        procs.append(subprocess.Popen(cmd, cwd=cwd, env={**env, **extra_env}, stdout=log, stderr=subprocess.STDOUT))

    conf = (ROOT / "services" / "rsu" / "mosquitto.conf").read_text()
    for rsu_id in ("rsu-1", "rsu-2"):
        mqtt_port, http_port = free_port(), free_port()
        (tmp / f"{rsu_id}.conf").write_text(conf.replace("listener 1883", f"listener {mqtt_port}"))
        start(["mosquitto", "-c", str(tmp / f"{rsu_id}.conf")], f"mosquitto-{rsu_id}", tmp, {})
        start([sys.executable, "-m", "uvicorn", "rsu_app:app", "--port", str(http_port)], rsu_id,
              ROOT / "services" / "rsu",
              dict(RSU_ID=rsu_id, START_BROKER="0", MQTT_PORT=str(mqtt_port), SCHEMA_DIR=str(ROOT / "schema"),
                   PUBLIC_HOST="127.0.0.1", PUBLIC_HTTP_PORT=str(http_port), AGG_WINDOW_S="1"))
        rsus[rsu_id] = {"mqtt": mqtt_port, "url": f"http://127.0.0.1:{http_port}"}

    svc_dir = tmp / "service"            # same layout as the container: app files + schema/
    svc_dir.mkdir()
    for f in ("app.py", "alerts.py", "dashboard.html"):
        shutil.copy(ROOT / "services" / "v2x-service" / f, svc_dir / f)
    shutil.copytree(ROOT / "schema", svc_dir / "schema")
    svc_port = free_port()
    start([sys.executable, "-m", "uvicorn", "app:app", "--port", str(svc_port)], "v2x-service", svc_dir, {})
    service = f"http://127.0.0.1:{svc_port}"

    assert wait_for(lambda: get_json(service + "/health")["ok"]), "V2X-SERVICE did not start"
    for r in rsus.values():   # started and subscribed to SNS
        assert wait_for(lambda: get_json(r["url"] + "/stats")["sns_endpoint"]), "RSU did not subscribe to SNS"
    yield {"tmp": tmp, "env": env, "rsus": rsus, "service": service, "aws": clients}
    for p in procs:
        p.terminate()
    for p in procs:
        p.wait(timeout=10)
    server.stop()


def post(url):
    urllib.request.urlopen(urllib.request.Request(url, method="POST"), timeout=3).read()


def test_event_and_alert_paths_end_to_end(system):
    rsus, service = system["rsus"], system["service"]
    post(rsus["rsu-2"]["url"] + "/admin/uplink?up=false")           # cloud link of rsu-2 lost during the run
    out = subprocess.run(
        [sys.executable, "-m", "simulator", "--scenario", "simulator/scenarios/accident.yaml", "--seed", "42",
         "--transport", "mqtt", "--rsu1", f"127.0.0.1:{rsus['rsu-1']['mqtt']}",
         "--rsu2", f"127.0.0.1:{rsus['rsu-2']['mqtt']}", "--time-scale", "20", "--duration", "100",
         "--linger", "6", "--out", str(system["tmp"] / "runs")],
        cwd=ROOT, env=system["env"], capture_output=True, text=True, timeout=120)
    assert out.returncode == 0, out.stderr
    summary = json.loads(out.stdout[out.stdout.index("{"):])
    run_dir = system["tmp"] / "runs" / summary["run_id"]
    alerts = [json.loads(line) for line in (run_dir / "alerts_received.jsonl").read_text().splitlines()]

    s1, s2 = (get_json(rsus[r]["url"] + "/stats") for r in ("rsu-1", "rsu-2"))
    # vehicles -> RSUs over MQTT, routed by location.rsu_id
    assert s1["received"] > 0 and s2["received"] > 0 and s1["invalid"] == s2["invalid"] == 0
    assert s1["received"] + s2["received"] == summary["mqtt"]["published"]
    # local alerts: generated and delivered by the RSU itself. With seed 42 the crash happens on S06 (rsu-2),
    # whose uplink is down: the local alert still reaches the vehicles, because it never needs the cloud.
    local = [a for a in alerts if a["alert"]["origin"] == "rsu"]
    assert {"local_crash", "local_hard_braking"} <= {a["alert"]["alert_type"] for a in local}
    assert any(a["alert"]["alert_type"] == "local_crash" and a["rsu_id"] == "rsu-2" and a["vehicles"] for a in local)
    # RSU -> SQS -> V2X-SERVICE -> DynamoDB, and cloud alert -> SNS -> both RSUs -> vehicles
    report = get_json(service + "/report")
    assert report["stored"] > 0 and report["alerts"] >= 1 and report["sns_published"] >= 1
    assert s1["cloud_alerts_received"] >= 1 and s2["cloud_alerts_received"] >= 1        # SNS fan-out to both RSUs
    cloud = [a for a in alerts if a["alert"]["origin"] == "cloud"]
    assert any(a["alert"]["alert_type"] == "sudden_braking" and a["vehicles"] for a in cloud)

    # rsu-2 kept its events while its uplink was down, and flushes them when it comes back
    assert s2["uplink_up"] is False and s2["buffered"] > 0 and s2["forwarded"] == 0
    post(rsus["rsu-2"]["url"] + "/admin/uplink?up=true")
    assert wait_for(lambda: get_json(rsus["rsu-2"]["url"] + "/stats")["buffered"] == 0, timeout=20)
    assert get_json(rsus["rsu-2"]["url"] + "/stats")["forwarded"] == s2["buffered"]
    ddb = system["aws"]["dynamodb"]
    stored = lambda: ddb.scan(TableName="v2x-events")["Items"]   # noqa: E731
    assert wait_for(lambda: any(i["source_id"]["S"] == "rsu-2" for i in stored()))         # rsu-2 density events
    assert wait_for(lambda: any(i["event_type"]["S"] == "crash" for i in stored()))        # buffered crash event
