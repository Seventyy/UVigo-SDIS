#!/usr/bin/env python3
"""Runs the Deliverable 2 experiments and writes their result tables to results/ (CSV + Markdown on screen).

  python infra/scripts/experiments.py delivery --factor drop      # Exp. 1: baseline + loss 10 % and 30 %
  python infra/scripts/experiments.py delivery --factor delay     #         or delay 100-300 / 500-1500 ms (dup, reorder)
  python infra/scripts/experiments.py load --factor rate          # Exp. 2: baseline + event rate x3 and x9
  python infra/scripts/experiments.py failure                     # alternative Exp. 2: V2X-SERVICE down for 60 s

By default every run goes through the RSUs (simulator -> MQTT -> RSU -> SQS -> V2X-SERVICE); the RSU addresses are
looked up by their Name tags (rsu-1, rsu-2), or given with --rsu1/--rsu2. --via sqs sends straight to SQS (the
Deliverable 1 path). Needs live AWS credentials and the deployed system (infra/aws/bootstrap.py + deployment).
Each run uses a fresh random seed, because repeating a seed repeats the event ids and they would be discarded
as duplicates. Runs must not overlap: do not run two experiments (or a demo) against the same queue at once.
"""
import argparse
import csv
import json
import os
import random
import shlex
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import v2xlab  # noqa: E402

REPO = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))
FLAG = {"dup": "--dup", "drop": "--drop", "delay": "--delay-ms", "reorder": "--reorder-window",
        "rate": "--rate-scale", "vehicles": "--vehicles", "burst": "--burst"}
LEVELS = {"dup": ["0.1", "0.3"], "drop": ["0.1", "0.3"], "delay": ["100:300", "500:1500"], "reorder": ["5", "20"],
          "rate": ["3", "9"], "vehicles": ["15", "30"], "burst": ["60:120:3", "60:120:9"]}
# The simulator emits at most one event per source per 0.1 s step, so rate factors above 10 change nothing
# (1 Hz positions x 10 = 10 Hz). For more load use more vehicles (--factor vehicles) or a higher --time-scale.
MAX_RATE_SCALE = 10
EDGE_COLS = ["rsu_received", "rsu_duplicate", "rsu_invalid", "rsu_accepted", "rsu_forwarded", "rsu_dropped_overflow",
             "rsu_local_alerts", "rsu_cloud_alerts_relayed"]


def simulator_cmd(args, extra):
    cmd = [sys.executable, "-m", "simulator", "--scenario", args.scenario, "--time-scale", str(args.time_scale),
           "--seed", str(random.randint(1000, 99999))]
    if args.duration:
        cmd += ["--duration", str(args.duration)]
    if args.via == "rsu":
        cmd += ["--transport", "mqtt", "--rsu1", f"{args.rsu1}:1883", "--rsu2", f"{args.rsu2}:1883"]
    else:
        cmd += ["--transport", "sqs"]
    return cmd + (shlex.split(args.sim_args) if args.sim_args else []) + extra


def resolve_rsus(args):
    if args.via != "rsu":
        args.rsu_urls = {}
        return
    if not (args.rsu1 and args.rsu2):
        found = v2xlab.instances_by_name(["rsu-1", "rsu-2"])
        if len(found) < 2:
            sys.exit("rsu-1 / rsu-2 not running: start the lab, run infra/aws/bootstrap.py, or pass --rsu1/--rsu2")
        args.rsu1 = args.rsu1 or found["rsu-1"][1]
        args.rsu2 = args.rsu2 or found["rsu-2"][1]
    args.rsu_urls = {"rsu-1": f"http://{args.rsu1}:8080", "rsu-2": f"http://{args.rsu2}:8080"}
    for rsu_id, url in args.rsu_urls.items():
        st = v2xlab.rsu_stats(url)
        if st is None:
            sys.exit(f"{rsu_id} does not answer at {url}/stats (container deployed? port 8080 open?)")
        if not st.get("uplink_up", True):
            sys.exit(f"{rsu_id} has its uplink switched off: POST {url}/admin/uplink?up=true first")
        print(f"{rsu_id}: {url}  (SNS endpoint {st.get('sns_endpoint')})")


def rsu_snapshot(args):
    return {rsu_id: v2xlab.rsu_stats(url) for rsu_id, url in args.rsu_urls.items()}


def parse_summary(stdout):
    return json.loads(stdout[stdout.index("{"):])


def run_dir_of(summary):
    return os.path.join(REPO, "runs", summary["run_id"])


def table(rows, columns):
    lines = ["| " + " | ".join(columns) + " |", "|" + "---|" * len(columns)]
    lines += ["| " + " | ".join(str(r.get(c, "")) for c in columns) + " |" for r in rows]
    return "\n".join(lines)


def save(rows, columns, name):
    os.makedirs(os.path.join(REPO, "results"), exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    path = os.path.join(REPO, "results", f"{name}-{stamp}.csv")
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)
    print(f"\nsaved {path}\n\n" + table(rows, columns))


def finish(sampler, t_sim_end, t_start, run_dir, args):
    """Waits for the queue to drain, then collects the metrics of the run."""
    os.makedirs(os.path.join(REPO, "results"), exist_ok=True)
    drained_at = sampler.wait_drained(since=t_sim_end, timeout=args.drain_timeout)
    time.sleep(args.settle)     # let the last writes reach DynamoDB (and the RSUs flush their last window)
    metrics = v2xlab.run_metrics(run_dir)
    metrics["max_queue_depth"] = sampler.max_depth(since=t_start)
    metrics["drain_s"] = round(max(0.0, drained_at - t_sim_end), 1) if drained_at else "not drained"
    metrics["dead_letter"] = sampler.dead_letters()
    sampler.write_csv(os.path.join(REPO, "results", f"{metrics['run_id']}-queue-depth.csv"), since=t_start)
    return metrics


def run_condition(args, sampler, label, extra, during=None):
    """One simulator run with RSU counters before/after; `during(sim_wall_s)` runs in parallel (e.g. sampling)."""
    print(f"\n=== {label} ===", flush=True)
    before = rsu_snapshot(args)
    t_start = time.time()
    sim = subprocess.Popen(simulator_cmd(args, extra), cwd=REPO, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                           text=True)
    side = {}
    worker = threading.Thread(target=lambda: side.update(during() or {}), daemon=True) if during else None
    if worker:
        worker.start()
    stdout, stderr = sim.communicate()
    t_end = time.time()
    if sim.returncode != 0:
        sys.exit(f"simulator failed:\n{stderr}")
    if worker:
        worker.join(timeout=90)
    m = finish(sampler, t_end, t_start, run_dir_of(parse_summary(stdout)), args)
    if args.rsu_urls:
        m.update(v2xlab.rsu_delta(before, rsu_snapshot(args)))
        if m.get("rsu_accepted") is not None:
            m["edge_lost"] = max(0, m["distinct_sent"] - m["rsu_accepted"])   # distinct events that never got in
    m.update(side, condition=label, sim_wall_s=round(t_end - t_start, 1))
    print(json.dumps({k: m.get(k) for k in ("published", "rsu_accepted", "rsu_duplicate", "critical_stored", "lost",
                                            "p95_ms", "max_queue_depth", "consistent")}), flush=True)
    return m


def conditions(factor):
    return [("baseline", [])] + [(f"{factor}={lv}", [FLAG[factor], lv]) for lv in LEVELS[factor]]


def delivery(args):
    sampler = v2xlab.QueueSampler(interval=2.0).start()
    rows = []
    try:
        for rep in range(args.repeats):
            for label, extra in conditions(args.factor):
                rows.append(run_condition(args, sampler, f"{label} (rep {rep + 1})" if args.repeats > 1 else label, extra))
    finally:
        sampler.stop()
    if args.via == "rsu":
        cols = ["condition", "run_id", "generated", "dropped_injected", "duplicated_injected", "published",
                "distinct_sent"] + EDGE_COLS + ["edge_lost", "critical_sent", "critical_stored", "lost",
                "unexpected_stored", "density_stored", "alerts_expected", "alerts_stored", "consistent", "p50_ms",
                "p95_ms", "local_alert_p50_ms", "cloud_alert_p50_ms", "max_queue_depth", "drain_s", "dead_letter"]
    else:
        cols = ["condition", "run_id", "generated", "dropped_injected", "duplicated_injected", "sent",
                "accepted_stored", "lost", "duplicate_processed", "consistent", "p50_ms", "p95_ms",
                "max_queue_depth", "drain_s", "dead_letter", "alerts"]
    save(rows, cols, f"delivery-{args.factor}-{args.via}")


def load(args):
    if args.factor not in ("rate", "vehicles", "burst"):
        sys.exit("load: --factor must be rate, vehicles or burst")
    names = ["rsu-1", "rsu-2", "v2x-service"]
    targets = v2xlab.instances_by_name(names) if args.resources else {}

    def sample_resources():
        """docker stats of every instance, taken once in the middle of the run (through SSM)."""
        time.sleep(args.resource_delay)
        out = {}
        for name in names:
            if name in targets:
                out[f"cpu_{name}"] = v2xlab.container_cpu(targets[name][0]).replace("\n", "; ")
        return out

    sampler = v2xlab.QueueSampler(interval=2.0).start()
    rows = []
    try:
        for rep in range(args.repeats):
            for label, extra in conditions(args.factor):
                m = run_condition(args, sampler, f"{label} (rep {rep + 1})" if args.repeats > 1 else label, extra,
                                  during=sample_resources if targets else None)
                wall = max(m["sim_wall_s"], 0.1)
                sent = m.get("distinct_sent") or m.get("sent") or 0
                stored = m.get("stored_total", m.get("accepted_stored")) or 0
                errors = (m.get("edge_lost") or 0) + (m.get("lost") or 0) + (m.get("dead_letter") or 0)
                m.update(edge_msgs_per_s=round((m.get("rsu_received") or m.get("sent") or 0) / wall, 1),
                         cloud_events_per_s=round(stored / wall, 2), errors=errors,
                         error_rate=round(errors / sent, 4) if sent else None)
                rows.append(m)
    finally:
        sampler.stop()
    cols = ["condition", "run_id", "sim_wall_s", "published", "edge_msgs_per_s", "rsu_received", "rsu_forwarded",
            "stored_total", "cloud_events_per_s", "p50_ms", "p95_ms", "density_p95_ms", "max_queue_depth", "drain_s",
            "errors", "error_rate", "rsu_dropped_overflow", "consistent",
            "cpu_rsu-1", "cpu_rsu-2", "cpu_v2x-service"]
    if args.via != "rsu":
        cols = [c for c in cols if not c.startswith("rsu_")]
    save(rows, cols, f"load-{args.factor}-{args.via}")


def failure(args):
    instance_id, ip = v2xlab.service_instance()
    base_url = args.service_url or f"http://{ip}:8080"
    print(f"service instance {instance_id}, report at {base_url}/report")
    sampler = v2xlab.QueueSampler(interval=2.0).start()
    try:
        before = rsu_snapshot(args)
        t_start = time.time()
        sim = subprocess.Popen(simulator_cmd(args, []), cwd=REPO, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, text=True)
        time.sleep(args.down_after)
        print(f"[{args.down_after}s] stopping v2x-service", flush=True)
        t_stop = time.time()
        status, _ = v2xlab.run_on_instance(instance_id, "docker stop -t 2 v2x-service")
        print(f"   stop: {status}", flush=True)
        time.sleep(max(0, args.down_for - (time.time() - t_stop)))
        depth_at_restart = sampler.depth_at(time.time())
        t_restart = time.time()
        status, _ = v2xlab.run_on_instance(instance_id, "docker start v2x-service")
        print(f"[+{round(t_restart - t_stop)}s] restarted v2x-service: {status}", flush=True)
        stdout, stderr = sim.communicate()
        t_sim_end = time.time()
        if sim.returncode != 0:
            sys.exit(f"simulator failed:\n{stderr}")
        summary = parse_summary(stdout)
        m = finish(sampler, max(t_sim_end, t_restart), t_start, run_dir_of(summary), args)
        if args.rsu_urls:
            m.update(v2xlab.rsu_delta(before, rsu_snapshot(args)))
    finally:
        sampler.stop()
    after = v2xlab.service_report(base_url) or {}
    drained = m["drain_s"]
    m.update(condition=f"service down {args.down_for}s", downtime_s=round(t_restart - t_stop),
             unprocessed_at_restart=depth_at_restart,
             recovery_s=round(sampler_recovery(sampler, t_restart), 1) if drained != "not drained" else drained,
             service_received_since_restart=after.get("received"), service_duplicate_since_restart=after.get("duplicate"))
    stored = "critical_stored" if args.via == "rsu" else "accepted_stored"
    save([m], ["condition", "run_id", "generated", "downtime_s", "max_queue_depth", "unprocessed_at_restart",
               "recovery_s", "service_received_since_restart", "service_duplicate_since_restart",
               stored, "lost", "consistent", "p95_ms", "dead_letter"], f"failure-{args.via}")


def sampler_recovery(sampler, t_restart):
    """Seconds from the restart until the queue is empty (first empty sample after the restart)."""
    empty = [t for t, w, f, _ in sampler.samples if t >= t_restart and w + f == 0]
    return (empty[0] - t_restart) if empty else float("nan")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("experiment", choices=["delivery", "load", "failure"])
    p.add_argument("--factor", choices=list(FLAG), help="anomaly (delivery: drop, delay, dup, reorder) or load "
                   "factor (load: rate, vehicles, burst)")
    p.add_argument("--levels", help="comma-separated levels instead of the defaults, e.g. 0.05,0.2 or 4,16")
    p.add_argument("--via", choices=["rsu", "sqs"], default="rsu", help="rsu: through the RSUs (default)")
    p.add_argument("--rsu1", help="public IP of rsu-1 (default: looked up by its Name tag)")
    p.add_argument("--rsu2", help="public IP of rsu-2")
    p.add_argument("--scenario", default="simulator/scenarios/accident.yaml")
    p.add_argument("--duration", type=float, help="override the scenario's duration (model seconds)")
    p.add_argument("--repeats", type=int, default=1)
    p.add_argument("--time-scale", type=float, default=10)
    p.add_argument("--sim-args", default="", help="extra simulator arguments, appended as they are")
    p.add_argument("--no-resources", dest="resources", action="store_false", help="load: skip docker stats via SSM")
    p.add_argument("--resource-delay", type=float, default=12, help="load: seconds into the run to sample CPU")
    p.add_argument("--down-after", type=float, default=15, help="failure: seconds before stopping the service")
    p.add_argument("--down-for", type=float, default=60, help="failure: seconds the service stays down")
    p.add_argument("--service-url", default="", help="failure: base URL of the service (default: looked up)")
    p.add_argument("--drain-timeout", type=float, default=240)
    p.add_argument("--settle", type=float, default=8)
    args = p.parse_args()
    args.factor = args.factor or {"delivery": "drop", "load": "rate", "failure": "drop"}[args.experiment]
    if args.levels:
        LEVELS[args.factor] = args.levels.split(",")
    if args.factor == "rate" and any(float(lv) > MAX_RATE_SCALE for lv in LEVELS["rate"]):
        print(f"warning: rate factors above {MAX_RATE_SCALE} are capped by the simulation step", file=sys.stderr)
    resolve_rsus(args)
    {"delivery": delivery, "load": load, "failure": failure}[args.experiment](args)


if __name__ == "__main__":
    main()
