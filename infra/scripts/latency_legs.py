#!/usr/bin/env python3
"""Splits the latency of the events stored in the cloud into its three legs, for one simulator run.

  python infra/scripts/latency_legs.py runs/<run_id>

  vehicle -> RSU   rsu_received_time - event_time      (laptop clock vs EC2 clock: includes any clock offset)
  inside the RSU   rsu_forward_time - rsu_received_time (waiting for aggregation or for the uplink batch)
  RSU -> cloud     cloud_received_time - rsu_forward_time (SQS wait plus service processing; two EC2 clocks)

Only events created by vehicles are used (the RSU's own density summaries have no vehicle leg).
"""
import json
import os
import sys
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import v2xlab  # noqa: E402


def leg_stats(run_dir, ddb=None, grace_s=10):
    if ddb is None:
        import boto3
        ddb = boto3.client("dynamodb", region_name=v2xlab.REGION)
    run = os.path.basename(os.path.normpath(run_dir))
    start = datetime.strptime(run[:15], "%Y%m%d-%H%M%S").replace(tzinfo=timezone.utc)
    with open(os.path.join(run_dir, "summary.json"), encoding="utf-8") as f:
        wall = float(json.load(f).get("wall_s", 0))
    window = {":a": {"S": v2xlab._iso(start - timedelta(seconds=2))},
              ":b": {"S": v2xlab._iso(start + timedelta(seconds=wall + grace_s))}}
    legs = {"vehicle_to_rsu_ms": [], "inside_rsu_ms": [], "rsu_to_cloud_ms": [], "total_ms": []}
    for it in v2xlab._scan(ddb, TableName="v2x-events",
                           ProjectionExpression="event_time, source_type, #t",
                           ExpressionAttributeNames={"#t": "trace"},
                           FilterExpression="event_time BETWEEN :a AND :b", ExpressionAttributeValues=window):
        if it.get("source_type", {}).get("S") != "vehicle":
            continue
        tr = it.get("trace", {}).get("M", {})
        try:
            t0 = v2xlab._ts(it["event_time"]["S"])
            t1 = v2xlab._ts(tr["rsu_received_time"]["S"])
            t2 = v2xlab._ts(tr["rsu_forward_time"]["S"])
            t3 = v2xlab._ts(tr["cloud_received_time"]["S"])
        except KeyError:
            continue
        for name, delta in (("vehicle_to_rsu_ms", t1 - t0), ("inside_rsu_ms", t2 - t1),
                            ("rsu_to_cloud_ms", t3 - t2), ("total_ms", t3 - t0)):
            legs[name].append(delta.total_seconds() * 1000)
    out = {"run": run, "vehicle_events_stored": len(legs["total_ms"])}
    for name, values in legs.items():
        values.sort()
        out[name.replace("_ms", "_p50_ms")] = round(v2xlab.percentile(values, 0.50)) if values else None
        out[name.replace("_ms", "_p95_ms")] = round(v2xlab.percentile(values, 0.95)) if values else None
    return out


if __name__ == "__main__":
    for path in sys.argv[1:]:
        for k, v in leg_stats(path).items():
            print(f"{k:28} {v}")
        print()
