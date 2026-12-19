"""Cloud Run consumer: valid events are stored, bad ones rejected. BigQuery is replaced by a fake."""
import base64
import json
import sys
from unittest.mock import MagicMock

import pytest

import ai4i_rules as rules

BASE = dict(product_serial="L00001", product_type="L", air_temp_k=300.0, process_temp_k=310.0,
            rotational_speed_rpm=1500, torque_nm=40.0, tool_wear_min=100, machine_failure_raw=0,
            **dict.fromkeys(rules.MODES, 0))


@pytest.fixture
def consumer(monkeypatch):
    fake_cloud = MagicMock()
    monkeypatch.setitem(sys.modules, "google.cloud", fake_cloud)
    monkeypatch.delitem(sys.modules, "main", raising=False)
    import main
    main.bq.insert_rows_json.return_value = []   # [] = BigQuery reports no errors
    yield main
    sys.modules.pop("main", None)


def send(consumer, event):
    data = base64.b64encode(json.dumps(event).encode()).decode()
    return consumer.app.test_client().post("/events", json={"message": {"data": data}})


def test_valid_event_is_inserted_with_event_id_as_insert_id(consumer):
    event = rules.simulate_event(BASE, 10001)
    assert send(consumer, event).status_code == 200
    (_, rows), options = consumer.bq.insert_rows_json.call_args
    assert rows[0]["cycle_id"] == 10001
    assert options["row_ids"] == [event["event_id"]]


@pytest.mark.parametrize("change", [
    {"torque_nm": None},           # missing value
    {"torque_nm": "not a number"},
    {"product_type": "X"},
    {"machine_id": "MC-H01"},      # H machine for an L product
])
def test_invalid_event_is_rejected(consumer, change):
    event = {**rules.simulate_event(BASE, 10001), **change}
    assert send(consumer, event).status_code == 400
    consumer.bq.insert_rows_json.assert_not_called()


def test_bigquery_error_returns_500_so_pubsub_retries(consumer):
    consumer.bq.insert_rows_json.return_value = [{"errors": ["backend error"]}]
    assert send(consumer, rules.simulate_event(BASE, 10001)).status_code == 500
