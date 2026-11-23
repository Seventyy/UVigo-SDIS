"""Creates the queue, tables and topic in the local AWS emulator (moto) of docker-compose.local.yml.
Uses the same definitions as infra/aws/bootstrap.py. Never point this at real AWS: it needs AWS_ENDPOINT_URL."""
import os
import sys
import time

import boto3

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import bootstrap  # noqa: E402  (copied next to this file in the image)

if not os.environ.get("AWS_ENDPOINT_URL"):
    sys.exit("AWS_ENDPOINT_URL is not set: this script only targets the local emulator")
for attempt in range(30):
    try:
        clients = {n: boto3.client(n, region_name="us-east-1") for n in ("sqs", "dynamodb", "sns")}
        bootstrap.ensure_queues(clients["sqs"])
        bootstrap.ensure_tables(clients["dynamodb"])
        bootstrap.ensure_topic(clients["sns"])
        print("local AWS resources ready", flush=True)
        break
    except Exception as e:  # emulator not ready yet
        print(f"waiting for the emulator ({e})", flush=True)
        time.sleep(1)
else:
    sys.exit(1)
