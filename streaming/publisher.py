"""Streaming path S1 - simulated machine gateway.

Publishes N events to the Pub/Sub topic. Each event is one machine cycle in the
exact schema of ai4i_warehouse.fact_machine_cycle, plus a unique event_id and
an event_ts timestamp. Values are realistic: a random historical cycle with
small sensor noise, run through the same rules as the batch job.

Needs GCP_PROJECT (not for --dry-run):
  python3 publisher.py --count 20            # publish 20 events and prove they arrived
  python3 publisher.py --dry-run              # print one sample event, publish nothing
"""
import argparse
import csv
import json
import os
import random
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from ai4i_rules import simulate_event  # noqa: E402

PROJECT = os.environ.get("GCP_PROJECT", "your-gcp-project")
TOPIC = "group9-ai4i-events-topic"
TABLE = "ai4i_warehouse.fact_machine_cycle"


def load_source(path):
    with open(path, newline="", encoding="utf-8-sig") as f:
        return list(csv.DictReader(f))


CSV_KEYS = {"Product ID": "product_serial", "Type": "product_type",
            "Air temperature [K]": "air_temp_k", "Process temperature [K]": "process_temp_k",
            "Rotational speed [rpm]": "rotational_speed_rpm", "Torque [Nm]": "torque_nm",
            "Tool wear [min]": "tool_wear_min", "Machine failure": "machine_failure_raw",
            "TWF": "twf", "HDF": "hdf", "PWF": "pwf", "OSF": "osf", "RNF": "rnf"}


def make_event(src, cycle_id):
    """One realistic event: a historical CSV cycle + small sensor noise (shared rules)."""
    return simulate_event({k: src[c] for c, k in CSV_KEYS.items()}, cycle_id)


def count_rows(bq):
    r = list(bq.query(f"SELECT COUNT(*) n, MAX(cycle_id) mx, COUNTIF(event_id IS NOT NULL) s FROM `{PROJECT}.{TABLE}`").result())[0]
    return r.n, r.mx, r.s


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--count", type=int, default=20, help="number of events to publish")
    ap.add_argument("--csv", default=str(Path(__file__).resolve().parents[1] / "data" / "ai4i2020.csv"), help="historical CSV used as realistic source")
    ap.add_argument("--dry-run", action="store_true", help="print one event, publish nothing")
    ap.add_argument("--no-wait", action="store_true", help="do not poll BigQuery afterwards")
    a = ap.parse_args()

    source = load_source(a.csv)
    if a.dry_run:
        print(json.dumps(make_event(random.choice(source), 10001), indent=2))
        return

    from google.cloud import bigquery, pubsub_v1  # imported here so --dry-run needs no GCP libs

    bq = bigquery.Client(project=PROJECT)
    before, max_id, streamed = count_rows(bq)
    print(f"BEFORE  fact_machine_cycle rows = {before:,}  (streamed so far: {streamed})")

    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(PROJECT, TOPIC)
    futures = []
    for i in range(a.count):
        ev = make_event(random.choice(source), max_id + 1 + i)
        data = json.dumps(ev).encode("utf-8")
        futures.append(publisher.publish(topic_path, data, event_id=ev["event_id"]))
    ids = [f.result(timeout=60) for f in futures]
    print(f"PUBLISHED {len(ids)} events to {TOPIC} (cycle_id {max_id + 1} – {max_id + a.count})")

    if a.no_wait:
        return
    expected = before + a.count
    print(f"WAITING for {expected:,} rows ...")
    for _ in range(40):
        time.sleep(3)
        now, _, streamed = count_rows(bq)
        print(f"  rows = {now:,}")
        if now >= expected:
            break
    status = "OK – increased by exactly" if now == expected else "MISMATCH – increased by"
    print(f"AFTER   fact_machine_cycle rows = {now:,}  ->  {status} {now - before} (published {a.count})")


if __name__ == "__main__":
    main()
