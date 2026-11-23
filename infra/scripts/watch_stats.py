#!/usr/bin/env python3
"""One line per second with the counters of both RSUs and of V2X-SERVICE (for the demo and for checks).

  python infra/scripts/watch_stats.py                      # addresses looked up from the EC2 Name tags
  python infra/scripts/watch_stats.py --rsu1 IP --rsu2 IP --service IP
  python infra/scripts/watch_stats.py --once               # one check of everything, exit code 1 if a part is down
  python infra/scripts/watch_stats.py --local              # docker-compose.local.yml (localhost:8080/8081/8090)

Only HTTP GETs to /stats and /report: it never changes anything.
"""
import argparse
import json
import os
import sys
import time
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))


def get(url):
    try:
        with urllib.request.urlopen(url, timeout=3) as r:
            return json.load(r)
    except Exception:
        return None


def rsu_line(name, s):
    if s is None:
        return f"{name}: DOWN"
    return (f"{name}: recv={s['received']} dup={s['duplicate']} inv={s['invalid']} fwd={s['forwarded']} "
            f"buf={s['buffered']} local={s['local_alerts']} cloud_in={s['cloud_alerts_received']} "
            f"relayed={s['cloud_alerts_relayed']} uplink={'up' if s['uplink_up'] else 'DOWN'}"
            f"{'' if s.get('sns_confirmed') else ' (SNS not confirmed)'}")


def service_line(r):
    if r is None:
        return "service: DOWN"
    return (f"service: recv={r['received']} stored={r['stored']} dup={r['duplicate']} inv={r['invalid']} "
            f"alerts={r['alerts']} sns_ok={r['sns_published']} sns_err={r['sns_errors']} queue={r['queue_depth']}")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--rsu1")
    p.add_argument("--rsu2")
    p.add_argument("--service")
    p.add_argument("--local", action="store_true")
    p.add_argument("--once", action="store_true")
    p.add_argument("--interval", type=float, default=1.0)
    a = p.parse_args()
    if a.local:
        urls = {"rsu-1": "http://localhost:8080", "rsu-2": "http://localhost:8081", "svc": "http://localhost:8090"}
    else:
        if not (a.rsu1 and a.rsu2 and a.service):
            import v2xlab
            found = v2xlab.instances_by_name(["rsu-1", "rsu-2", "v2x-service"])
            a.rsu1 = a.rsu1 or found.get("rsu-1", (None, None))[1]
            a.rsu2 = a.rsu2 or found.get("rsu-2", (None, None))[1]
            a.service = a.service or found.get("v2x-service", (None, None))[1]
        urls = {"rsu-1": f"http://{a.rsu1}:8080", "rsu-2": f"http://{a.rsu2}:8080", "svc": f"http://{a.service}:8080"}
        print(f"rsu-1 {a.rsu1}  rsu-2 {a.rsu2}  v2x-service {a.service}  (dashboard {urls['svc']})")
    while True:
        s1, s2 = get(urls["rsu-1"] + "/stats"), get(urls["rsu-2"] + "/stats")
        r = get(urls["svc"] + "/report")
        line = f"{time.strftime('%H:%M:%S')} | {rsu_line('rsu-1', s1)} | {rsu_line('rsu-2', s2)} | {service_line(r)}"
        print(line, flush=True)
        if a.once:
            if s1:
                print(f"rsu-1 SNS endpoint: {s1.get('sns_endpoint')} confirmed={s1.get('sns_confirmed')}")
            if s2:
                print(f"rsu-2 SNS endpoint: {s2.get('sns_endpoint')} confirmed={s2.get('sns_confirmed')}")
            sys.exit(0 if s1 and s2 and r else 1)
        time.sleep(a.interval)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
