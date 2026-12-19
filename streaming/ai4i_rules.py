"""Same business rules as src/transform.py (T1-T7), for ONE record at a time.

transform.py applies them to 10,000 rows in Spark; this module applies them to a
single streamed event in plain Python, so streamed rows look exactly like batch rows.
"""
import hashlib
import math
import random
import uuid
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
from zoneinfo import ZoneInfo

HDF_TEMP_DIFF_K, HDF_RPM = 8.6, 1380
PWF_MIN_W, PWF_MAX_W = 3500, 9000
TWF_WEAR_MIN = 200
OSF_LIMIT = {"L": 11000, "M": 12000, "H": 13000}
MODES = ["twf", "hdf", "pwf", "osf", "rnf"]

# Enrichment - same rules as src/enrich.py
MACHINES = {"L": 30, "M": 15, "H": 5}
TZ = ZoneInfo("Europe/Berlin")
SHIFTS = {"MORNING", "AFTERNOON", "NIGHT"}

# Per-product-type mean / sample std of the historical data (for the 3-sigma outlier flag)
STATS = {
    "L": {"rpm": (1539.4692, 180.4285), "torque": (39.9966, 10.0123)},
    "M": {"rpm": (1537.5989, 179.0598), "torque": (40.0173, 9.9922)},
    "H": {"rpm": (1538.1476, 173.1334), "torque": (39.8383, 9.6423)},
}

# Column order of ai4i_warehouse.fact_machine_cycle (loaded_at is set by the consumer)
FACT_COLUMNS = [
    "cycle_id", "product_serial", "product_type", "failure_mode_code", "wear_band_id",
    "air_temp_k", "process_temp_k", "air_temp_c", "process_temp_c", "temp_diff_k",
    "rotational_speed_rpm", "torque_nm", "power_w", "tool_wear_min",
    "strain_minnm", "strain_pct_of_limit",
    "machine_failure_raw", "twf", "hdf", "pwf", "osf", "rnf", "n_failure_modes",
    "is_failure", "label_issue",
    "heat_risk_flag", "power_risk_flag", "overstrain_risk_flag", "tool_wear_risk_flag",
    "statistical_outlier_flag", "is_anomaly", "risk_level",
    "event_id", "event_ts", "cycle_ts", "cycle_date", "shift", "machine_id",
]


def rnd(x, n):
    """Round half-up like Spark's round() (Python's round() rounds half to even)."""
    return float(Decimal(repr(x)).quantize(Decimal(1).scaleb(-n), rounding=ROUND_HALF_UP))


def build_fact_row(cycle_id, product_serial, product_type, air_temp_k, process_temp_k,
                   rpm, torque_nm, tool_wear_min, machine_failure_raw, modes, event_id, event_ts):
    """Return a dict with every fact-table column (except loaded_at)."""
    t = product_type.strip().upper()[:1]
    temp_diff = rnd(process_temp_k - air_temp_k, 2)
    power = rnd(torque_nm * rpm * 2 * math.pi / 60, 1)
    strain = rnd(tool_wear_min * torque_nm, 1)
    strain_pct = rnd(strain / OSF_LIMIT[t] * 100, 1)

    n_modes = sum(modes[m] for m in MODES)
    if n_modes > 1:
        code = "MULTIPLE"
    elif n_modes == 1:
        code = next(m.upper() for m in MODES if modes[m] == 1)
    elif machine_failure_raw == 1:
        code = "UNKNOWN"
    else:
        code = "NONE"
    label_issue = ("FAILURE_WITHOUT_MODE" if machine_failure_raw == 1 and n_modes == 0 else
                   "MODE_WITHOUT_FAILURE" if machine_failure_raw == 0 and n_modes > 0 else None)

    heat = temp_diff < HDF_TEMP_DIFF_K and rpm < HDF_RPM
    pwr = power < PWF_MIN_W or power > PWF_MAX_W
    strn = strain_pct > 100
    wear = tool_wear_min >= TWF_WEAR_MIN
    near = ((temp_diff < HDF_TEMP_DIFF_K + 0.4 and rpm < HDF_RPM + 70)
            or power < PWF_MIN_W * 1.15 or power > PWF_MAX_W * 0.95
            or strain_pct > 90 or tool_wear_min >= TWF_WEAR_MIN - 20)
    (rmu, rsd), (tmu, tsd) = STATS[t]["rpm"], STATS[t]["torque"]
    outlier = abs(rpm - rmu) / rsd > 3 or abs(torque_nm - tmu) / tsd > 3

    return {
        "cycle_id": cycle_id, "product_serial": product_serial.strip().upper(),
        "product_type": t, "failure_mode_code": code,
        "wear_band_id": min(tool_wear_min // 50, 5),
        "air_temp_k": air_temp_k, "process_temp_k": process_temp_k,
        "air_temp_c": rnd(air_temp_k - 273.15, 2), "process_temp_c": rnd(process_temp_k - 273.15, 2),
        "temp_diff_k": temp_diff, "rotational_speed_rpm": rpm, "torque_nm": torque_nm,
        "power_w": power, "tool_wear_min": tool_wear_min,
        "strain_minnm": strain, "strain_pct_of_limit": strain_pct,
        "machine_failure_raw": machine_failure_raw, **{m: modes[m] for m in MODES},
        "n_failure_modes": n_modes,
        "is_failure": int(machine_failure_raw == 1 or n_modes > 0), "label_issue": label_issue,
        "heat_risk_flag": int(heat), "power_risk_flag": int(pwr),
        "overstrain_risk_flag": int(strn), "tool_wear_risk_flag": int(wear),
        "statistical_outlier_flag": int(outlier),
        "is_anomaly": int(heat or pwr or strn or outlier),
        "risk_level": "HIGH" if (heat or pwr or strn or wear) else "MEDIUM" if near else "LOW",
        "event_id": event_id, "event_ts": event_ts,
    }


def shift_for(local_hour):
    return "MORNING" if 6 <= local_hour < 14 else "AFTERNOON" if 14 <= local_hour < 22 else "NIGHT"


def machine_for(event_id, product_type):
    """Same event -> always the same machine of the right product type (stable on retries)."""
    n = MACHINES[product_type]
    slot = int(hashlib.md5(event_id.encode()).hexdigest(), 16) % n + 1
    return f"MC-{product_type}{slot:02d}"


def enrich(row):
    """Add cycle_ts, cycle_date (Berlin), shift and machine_id to a fact row that has event_ts."""
    ts = datetime.fromisoformat(row["event_ts"].replace("Z", "+00:00"))
    local = ts.astimezone(TZ)
    row["cycle_ts"] = row["event_ts"]
    row["cycle_date"] = local.date().isoformat()
    row["shift"] = shift_for(local.hour)
    row.setdefault("machine_id", None)
    if not row["machine_id"]:
        row["machine_id"] = machine_for(row["event_id"], row["product_type"])
    return row


def simulate_event(base, cycle_id):
    """One realistic new event: a historical cycle (base) + small sensor noise, run through
    the batch rules and enriched with time / shift / machine.

    base keys: product_serial, product_type, air_temp_k, process_temp_k,
               rotational_speed_rpm, torque_nm, tool_wear_min, machine_failure_raw, twf..rnf
    """
    air = round(float(base["air_temp_k"]) + random.uniform(-0.3, 0.3), 1)
    proc = round(float(base["process_temp_k"]) + random.uniform(-0.3, 0.3), 1)
    rpm = int(round(int(base["rotational_speed_rpm"]) * random.uniform(0.98, 1.02)))
    torque = round(float(base["torque_nm"]) * random.uniform(0.97, 1.03), 1)
    wear = max(0, int(base["tool_wear_min"]) + random.randint(-3, 3))
    modes = {m: int(base[m]) for m in MODES}
    return enrich(build_fact_row(
        cycle_id=cycle_id, product_serial=base["product_serial"], product_type=base["product_type"],
        air_temp_k=air, process_temp_k=proc, rpm=rpm, torque_nm=torque, tool_wear_min=wear,
        machine_failure_raw=int(base["machine_failure_raw"]), modes=modes,
        event_id=str(uuid.uuid4()),
        event_ts=datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
    ))
