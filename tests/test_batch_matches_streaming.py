"""Batch and streaming must give the same result.

Every row of the original CSV goes through the streaming rules and is compared with the
output of the Spark job. Run src/transform.py first (see README, "Run it locally").
"""
import csv
import os
from pathlib import Path

import pytest

import ai4i_rules as rules

ROOT = Path(__file__).resolve().parents[1]
FACT = ROOT / "output" / "warehouse" / "fact_machine_cycle"


def streaming_rows():
    with open(ROOT / "data" / "ai4i2020.csv", newline="", encoding="utf-8-sig") as f:
        for r in csv.DictReader(f):
            yield rules.build_fact_row(
                cycle_id=int(r["UDI"]), product_serial=r["Product ID"], product_type=r["Type"],
                air_temp_k=float(r["Air temperature [K]"]), process_temp_k=float(r["Process temperature [K]"]),
                rpm=int(r["Rotational speed [rpm]"]), torque_nm=float(r["Torque [Nm]"]),
                tool_wear_min=int(r["Tool wear [min]"]), machine_failure_raw=int(r["Machine failure"]),
                modes={m: int(r[m.upper()]) for m in rules.MODES}, event_id=None, event_ts=None)


def test_streaming_rules_match_spark_on_all_rows():
    if not list(FACT.glob("*.parquet")):
        message = "Spark output not found, run src/transform.py first"
        # On GitHub the Spark job always runs before the tests, so missing output is an error there
        pytest.fail(message) if os.environ.get("CI") else pytest.skip(message)
    import duckdb

    result = duckdb.sql(f"SELECT * EXCLUDE (loaded_at) FROM '{FACT.as_posix()}/*.parquet'")
    batch = {row[0]: dict(zip(result.columns, row)) for row in result.fetchall()}
    assert result.columns[0] == "cycle_id"

    differences, rows = [], 0
    for stream in streaming_rows():
        rows += 1
        expected = batch[stream["cycle_id"]]
        differences += [(stream["cycle_id"], column, value, stream[column])
                        for column, value in expected.items() if stream[column] != value]
    assert rows == len(batch) == 10_000
    assert not differences, f"{len(differences)} differences, first: {differences[:5]}"
