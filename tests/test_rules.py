"""Business rules for one machine cycle (streaming/ai4i_rules.py)."""
import pytest

import ai4i_rules as rules

NO_MODES = dict.fromkeys(rules.MODES, 0)


def make_row(failure=0, modes=None, **changes):
    """A normal, healthy cycle. Each test changes only the values it is about."""
    values = dict(cycle_id=1, product_serial="L00001", product_type="L",
                  air_temp_k=300.0, process_temp_k=310.0, rpm=1500, torque_nm=40.0,
                  tool_wear_min=100, event_id="event-1", event_ts="2026-12-10T12:00:00+00:00")
    values.update(changes)
    return rules.build_fact_row(machine_failure_raw=failure, modes={**NO_MODES, **(modes or {})}, **values)


def test_normal_cycle_is_low_risk():
    row = make_row()
    assert row["risk_level"] == "LOW"
    assert row["is_anomaly"] == 0
    assert row["is_failure"] == 0
    assert row["failure_mode_code"] == "NONE"


# ------------------------------------------------------------- risk rules
@pytest.mark.parametrize("gap_k, rpm, expected", [
    (8.5, 1379, 1),   # small temperature gap and slow: heat cannot escape
    (8.6, 1379, 0),   # gap exactly on the limit
    (8.5, 1380, 0),   # speed exactly on the limit
])
def test_heat_rule_needs_small_gap_and_low_speed(gap_k, rpm, expected):
    row = make_row(air_temp_k=300.0, process_temp_k=300.0 + gap_k, rpm=rpm)
    assert row["heat_risk_flag"] == expected


@pytest.mark.parametrize("torque_nm, expected", [
    (22.0, 1),   # 3,456 W, below 3,500 W
    (22.5, 0),   # 3,534 W
    (57.0, 0),   # 8,954 W
    (57.5, 1),   # 9,032 W, above 9,000 W
])
def test_power_rule_has_lower_and_upper_limit(torque_nm, expected):
    assert make_row(rpm=1500, torque_nm=torque_nm)["power_risk_flag"] == expected


@pytest.mark.parametrize("product_type, limit", [("L", 11000), ("M", 12000), ("H", 13000)])
def test_overstrain_limit_depends_on_product_type(product_type, limit):
    at_limit = make_row(product_type=product_type, tool_wear_min=200, torque_nm=limit / 200)
    above = make_row(product_type=product_type, tool_wear_min=200, torque_nm=limit / 200 + 0.5)
    assert at_limit["overstrain_risk_flag"] == 0
    assert above["overstrain_risk_flag"] == 1


def test_tool_wear_is_high_risk_but_not_an_anomaly():
    assert make_row(tool_wear_min=199)["tool_wear_risk_flag"] == 0
    worn = make_row(tool_wear_min=200)
    assert worn["tool_wear_risk_flag"] == 1
    assert worn["risk_level"] == "HIGH"
    assert worn["is_anomaly"] == 0


def test_unusual_speed_is_an_anomaly():
    # More than 3 standard deviations above the mean speed, power still within limits
    row = make_row(rpm=2200, torque_nm=25.0)
    assert row["power_risk_flag"] == 0
    assert row["statistical_outlier_flag"] == 1
    assert row["is_anomaly"] == 1


def test_close_to_a_limit_is_medium_risk():
    assert make_row(tool_wear_min=179)["risk_level"] == "LOW"
    assert make_row(tool_wear_min=180)["risk_level"] == "MEDIUM"


# --------------------------------------------------------- failure labels
@pytest.mark.parametrize("failure, modes, code, is_failure, issue", [
    (1, {"hdf": 1}, "HDF", 1, None),
    (1, {"hdf": 1, "osf": 1}, "MULTIPLE", 1, None),
    (1, {}, "UNKNOWN", 1, "FAILURE_WITHOUT_MODE"),
    (0, {"rnf": 1}, "RNF", 1, "MODE_WITHOUT_FAILURE"),
])
def test_failure_labels_are_made_consistent(failure, modes, code, is_failure, issue):
    row = make_row(failure=failure, modes=modes)
    assert (row["failure_mode_code"], row["is_failure"], row["label_issue"]) == (code, is_failure, issue)
    assert row["machine_failure_raw"] == failure   # original value is kept


@pytest.mark.parametrize("minutes, band", [(0, 0), (49, 0), (50, 1), (249, 4), (250, 5), (400, 5)])
def test_tool_wear_band(minutes, band):
    assert make_row(tool_wear_min=minutes)["wear_band_id"] == band


# ---------------------------------------------------- time, shift, machine
@pytest.mark.parametrize("utc, date, shift", [
    ("2026-12-10T04:59:00+00:00", "2026-12-10", "NIGHT"),       # 05:59 in Berlin
    ("2026-12-10T05:00:00+00:00", "2026-12-10", "MORNING"),     # 06:00
    ("2026-12-10T13:00:00+00:00", "2026-12-10", "AFTERNOON"),   # 14:00
    ("2026-12-10T23:30:00+00:00", "2026-12-11", "NIGHT"),       # 00:30 on the next day
    ("2026-07-10T04:00:00+00:00", "2026-07-10", "MORNING"),     # 06:00 in summer time
])
def test_date_and_shift_use_berlin_time(utc, date, shift):
    row = rules.enrich(make_row(event_ts=utc))
    assert (row["cycle_date"], row["shift"]) == (date, shift)


@pytest.mark.parametrize("product_type, machines", [("L", 30), ("M", 15), ("H", 5)])
def test_machine_fits_product_type_and_is_repeatable(product_type, machines):
    allowed = {f"MC-{product_type}{n:02d}" for n in range(1, machines + 1)}
    chosen = [rules.machine_for(f"event-{i}", product_type) for i in range(1000)]
    assert set(chosen) == allowed
    assert chosen == [rules.machine_for(f"event-{i}", product_type) for i in range(1000)]
