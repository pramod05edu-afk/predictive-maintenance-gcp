"""Cloud Run service group9-ai4i-consumer.

  GET  /          health check (proves the service is reachable)
  POST /events    streaming path: Pub/Sub push -> validate -> insert 1 row into fact_machine_cycle
  POST /summary   automation path: Cloud Scheduler -> aggregate fact table -> MERGE 1 row per day
  POST /generate  event simulator: Cloud Scheduler (every 10 min) -> simulate N new machine cycles
                  -> publish them to the Pub/Sub topic (they then flow through /events like real data)

ai4i_rules.py (the same business rules as the Spark jobs, also used by publisher.py) must be
copied next to this file before deploying, see docs/setup.md.
"""
import base64
import json
import logging
import os
import random
from datetime import datetime, timezone

from flask import Flask, jsonify, request
from google.cloud import bigquery, pubsub_v1

import ai4i_rules

PROJECT = os.environ.get("GCP_PROJECT", "your-gcp-project")
DATASET = os.environ.get("BQ_DATASET", "ai4i_warehouse")
FACT = f"{PROJECT}.{DATASET}.fact_machine_cycle"
SUMMARY = f"{PROJECT}.{DATASET}.daily_machine_summary"
TOPIC = os.environ.get("PUBSUB_TOPIC", "group9-ai4i-events-topic")

INT_COLS = ["cycle_id", "wear_band_id", "rotational_speed_rpm", "tool_wear_min", "machine_failure_raw",
            "twf", "hdf", "pwf", "osf", "rnf", "n_failure_modes", "is_failure", "heat_risk_flag",
            "power_risk_flag", "overstrain_risk_flag", "tool_wear_risk_flag",
            "statistical_outlier_flag", "is_anomaly"]
FLOAT_COLS = ["air_temp_k", "process_temp_k", "air_temp_c", "process_temp_c", "temp_diff_k",
              "torque_nm", "power_w", "strain_minnm", "strain_pct_of_limit"]
STR_COLS = ["product_serial", "product_type", "failure_mode_code", "label_issue", "risk_level",
            "event_id", "event_ts", "cycle_ts", "cycle_date", "shift", "machine_id"]
REQUIRED = ["event_id", "event_ts", "cycle_id", "product_type", "failure_mode_code", "wear_band_id",
            "air_temp_k", "process_temp_k", "rotational_speed_rpm", "torque_nm", "tool_wear_min"]
ALLOWED = {"product_type": {"L", "M", "H"}, "risk_level": {"LOW", "MEDIUM", "HIGH"},
           "failure_mode_code": {"NONE", "TWF", "HDF", "PWF", "OSF", "RNF", "MULTIPLE", "UNKNOWN"}}

logging.basicConfig(level=logging.INFO)
app = Flask(__name__)
bq = bigquery.Client(project=PROJECT)


class BadEvent(ValueError):
    pass


def validate(ev):
    """Return a clean row in the fact-table schema, or raise BadEvent."""
    missing = [c for c in REQUIRED if ev.get(c) is None]
    if missing:
        raise BadEvent(f"missing fields: {missing}")
    row = {}
    try:
        for c in INT_COLS:
            row[c] = None if ev.get(c) is None else int(ev[c])
        for c in FLOAT_COLS:
            row[c] = None if ev.get(c) is None else float(ev[c])
        for c in STR_COLS:
            row[c] = None if ev.get(c) is None else str(ev[c])
    except (TypeError, ValueError) as e:
        raise BadEvent(f"wrong type: {e}")
    for c, allowed in ALLOWED.items():
        if row.get(c) is not None and row[c] not in allowed:
            raise BadEvent(f"{c}={row[c]!r} not in {sorted(allowed)}")
    if not 0 <= row["wear_band_id"] <= 5:
        raise BadEvent("wear_band_id out of range")
    # Time / shift / machine: events without them are enriched here.
    try:
        ai4i_rules.enrich(row)
    except (ValueError, KeyError) as e:
        raise BadEvent(f"cannot enrich event: {e}")
    t, mid = row["product_type"], row["machine_id"]
    if not (mid.startswith(f"MC-{t}") and mid[4:].isdigit()
            and 1 <= int(mid[4:]) <= ai4i_rules.MACHINES[t]):
        raise BadEvent(f"machine_id {mid!r} is not a {t} machine")
    row["loaded_at"] = datetime.now(timezone.utc).isoformat()
    return row


@app.get("/")
def health():
    return jsonify(service="group9-ai4i-consumer", status="ok",
                   endpoints=["/events", "/summary", "/generate"])


@app.post("/events")
def events():
    envelope = request.get_json(silent=True) or {}
    msg = envelope.get("message")
    if not msg or "data" not in msg:
        return jsonify(error="not a Pub/Sub push message"), 400
    try:
        ev = json.loads(base64.b64decode(msg["data"]).decode("utf-8"))
        row = validate(ev)
    except (BadEvent, ValueError) as e:
        # 4xx -> Pub/Sub retries, then moves the message to the dead-letter topic
        logging.warning("rejected message %s: %s", msg.get("messageId"), e)
        return jsonify(error=str(e)), 400

    # row_ids = event_id -> BigQuery drops a duplicate if Pub/Sub delivers the same event twice
    errors = bq.insert_rows_json(FACT, [row], row_ids=[row["event_id"]])
    if errors:
        logging.error("BigQuery insert failed: %s", errors)
        return jsonify(error=errors), 500  # 5xx -> Pub/Sub retries later
    logging.info("inserted event %s cycle %s", row["event_id"], row["cycle_id"])
    return jsonify(inserted=row["event_id"]), 200


SUMMARY_SQL = f"""
MERGE `{SUMMARY}` T
USING (
  SELECT
    CURRENT_DATE('Europe/Berlin')                                AS summary_date,
    COUNT(*)                                                     AS total_cycles,
    SUM(is_failure)                                              AS total_failures,
    ROUND(100 * AVG(is_failure), 2)                              AS failure_rate_pct,
    COUNTIF(risk_level = 'HIGH')                                 AS high_risk_cycles,
    SUM(is_anomaly)                                              AS anomalies,
    COUNTIF(event_id IS NOT NULL)                                AS streamed_events_total,
    COUNTIF(event_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR))     AS events_last_24h,
    COUNTIF(event_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
            AND is_failure = 1)                                  AS failures_last_24h,
    COUNTIF(event_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
            AND risk_level = 'HIGH')                             AS high_risk_last_24h,
    CURRENT_TIMESTAMP()                                          AS computed_at
  FROM `{FACT}`
) S
ON T.summary_date = S.summary_date
WHEN MATCHED THEN UPDATE SET
  total_cycles = S.total_cycles, total_failures = S.total_failures,
  failure_rate_pct = S.failure_rate_pct, high_risk_cycles = S.high_risk_cycles,
  anomalies = S.anomalies, streamed_events_total = S.streamed_events_total,
  events_last_24h = S.events_last_24h, failures_last_24h = S.failures_last_24h,
  high_risk_last_24h = S.high_risk_last_24h, computed_at = S.computed_at
WHEN NOT MATCHED THEN INSERT ROW
"""


@app.post("/summary")
def summary():
    job = bq.query(SUMMARY_SQL)
    job.result()
    row = list(bq.query(
        f"SELECT * FROM `{SUMMARY}` WHERE summary_date = CURRENT_DATE('Europe/Berlin')").result())[0]
    out = {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in dict(row).items()}
    logging.info("daily summary written: %s", out)
    return jsonify(status="ok", rows_affected=job.num_dml_affected_rows, summary=out), 200


_publisher = None
_base_rows = None
BASE_SQL = f"""
SELECT product_serial, product_type, air_temp_k, process_temp_k, rotational_speed_rpm, torque_nm,
       tool_wear_min, machine_failure_raw, twf, hdf, pwf, osf, rnf
FROM `{FACT}` WHERE event_id IS NULL
"""


@app.post("/generate")
def generate():
    """Simulated machine gateway in the cloud: publish N realistic new cycles to Pub/Sub."""
    global _publisher, _base_rows
    body = request.get_json(silent=True) or {}
    try:
        n = int(request.args.get("count", body.get("count", 5)))
    except (TypeError, ValueError):
        return jsonify(error="count must be a number"), 400
    n = max(1, min(n, 50))

    if _base_rows is None:  # historical cycles = realistic starting points (cached per instance)
        _base_rows = [dict(r) for r in bq.query(BASE_SQL).result()]
    if _publisher is None:
        _publisher = pubsub_v1.PublisherClient()
    topic_path = _publisher.topic_path(PROJECT, TOPIC)

    max_id = list(bq.query(f"SELECT MAX(cycle_id) AS mx FROM `{FACT}`").result())[0].mx
    events = [ai4i_rules.simulate_event(random.choice(_base_rows), max_id + 1 + i) for i in range(n)]
    futures = [_publisher.publish(topic_path, json.dumps(ev).encode("utf-8"), event_id=ev["event_id"])
               for ev in events]
    for f in futures:
        f.result(timeout=60)
    logging.info("generated %d events, cycle_id %d-%d", n, max_id + 1, max_id + n)
    return jsonify(status="ok", published=n, first_cycle_id=max_id + 1, last_cycle_id=max_id + n,
                   machines=sorted({e["machine_id"] for e in events}),
                   high_risk=sum(e["risk_level"] == "HIGH" for e in events)), 200


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 8080)))
