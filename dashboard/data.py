"""Data layer for the dashboard.

Every chart is built from ONE whitelisted query builder:
  * users pick metrics / dimensions from fixed lists (no free SQL -> no SQL injection)
  * every user value (dates, machines, ...) is sent as a query PARAMETER, never pasted into SQL
  * every BigQuery query has a cost cap (maximum_bytes_billed)

Backends
  bigquery (default, Cloud Run)  -> view ai4i_warehouse.v_cycle_enriched, live data
  duckdb   (local testing only)  -> same view rebuilt from the curated Parquet files
           DASHBOARD_BACKEND=duckdb DATA_DIR=output/curated streamlit run dashboard/app.py
"""
import os
import re
from dataclasses import dataclass, field
from datetime import date, datetime

import pandas as pd

BACKEND = os.environ.get("DASHBOARD_BACKEND", "bigquery")
PROJECT = os.environ.get("GCP_PROJECT", "your-gcp-project")
DATASET = os.environ.get("BQ_DATASET", "ai4i_warehouse")
MAX_BYTES_BILLED = 2 * 1024**3          # 2 GB per query - our view is < 5 MB, so this only stops accidents

# ----------------------------------------------------------------- dialects
# The few spots where BigQuery and DuckDB SQL differ.
if BACKEND == "bigquery":
    VIEW = f"`{PROJECT}.{DATASET}.v_cycle_enriched`"
    SUMMARY = f"`{PROJECT}.{DATASET}.daily_machine_summary`"
    WEEK = "DATE_TRUNC(cycle_date, WEEK(MONDAY))"
    HOUR_TS = "TIMESTAMP_TRUNC(cycle_ts, HOUR)"

    def in_list(col, p):
        return f"{col} IN UNNEST(@{p})"
else:
    VIEW = "v_cycle_enriched"
    SUMMARY = "daily_machine_summary"
    WEEK = "CAST(date_trunc('week', cycle_date) AS DATE)"
    HOUR_TS = "date_trunc('hour', cycle_ts)"

    def in_list(col, p):
        return f"list_contains(@{p}, {col})"

# --------------------------------------------------------------- whitelists
# name shown to the user -> (SQL expression, number format, additive?)
METRICS = {
    "Cycles":                 ("COUNT(*)", ",.0f", True),
    "Failures":               ("SUM(is_failure)", ",.0f", True),
    "Failure rate (%)":       ("ROUND(100 * AVG(is_failure), 2)", ".2f", False),
    "High-risk cycles":       ("SUM(CASE WHEN risk_level = 'HIGH' THEN 1 ELSE 0 END)", ",.0f", True),
    "High-risk share (%)":    ("ROUND(100 * AVG(CASE WHEN risk_level = 'HIGH' THEN 1 ELSE 0 END), 2)", ".2f", False),
    "Anomalies":              ("SUM(is_anomaly)", ",.0f", True),
    "Avg tool wear (min)":    ("ROUND(AVG(tool_wear_min), 1)", ".1f", False),
    "Avg torque (Nm)":        ("ROUND(AVG(torque_nm), 2)", ".2f", False),
    "Avg power (W)":          ("ROUND(AVG(power_w), 0)", ",.0f", False),
    "Avg speed (rpm)":        ("ROUND(AVG(rotational_speed_rpm), 0)", ",.0f", False),
    "Avg process temp (°C)":  ("ROUND(AVG(process_temp_c), 2)", ".2f", False),
    "Avg temp difference (K)": ("ROUND(AVG(temp_diff_k), 2)", ".2f", False),
    "Max strain (% of limit)": ("ROUND(MAX(strain_pct_of_limit), 1)", ".1f", False),
}

# name -> (SQL expression, sort expression or None = sort by value, is_time)
DIMENSIONS = {
    "Hour":            (HOUR_TS, f"MIN({HOUR_TS})", True),
    "Day":             ("cycle_date", "MIN(cycle_date)", True),
    "Week":            (WEEK, f"MIN({WEEK})", True),
    "Month":           ("year_month", "MIN(year_month)", True),
    "Day of week":     ("day_name", "MIN(day_of_week)", False),
    "Shift":           ("shift", "MIN(CASE shift WHEN 'MORNING' THEN 1 WHEN 'AFTERNOON' THEN 2 ELSE 3 END)", False),
    "Product quality": ("quality_level", "MIN(CASE product_type WHEN 'L' THEN 1 WHEN 'M' THEN 2 ELSE 3 END)", False),
    "Production line": ("line_name", "MIN(line_name)", False),
    "Machine":         ("machine_id", None, False),
    "Failure mode":    ("failure_mode_name", None, False),
    "Risk level":      ("risk_level", "MIN(CASE risk_level WHEN 'LOW' THEN 1 WHEN 'MEDIUM' THEN 2 ELSE 3 END)", False),
    "Tool wear band":  ("wear_band_label", "MIN(wear_band_id)", False),
    "Data source":     ("source", None, False),
}


# ------------------------------------------------------------------ filters
def _ts(value):
    """BigQuery takes time-zone aware timestamps; the local DuckDB copy stores naive UTC."""
    if BACKEND != "bigquery" and value.tzinfo is not None:
        from datetime import timezone
        return value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


def day_floor(ts):
    """Partition-pruning bound for a time filter: cycle_date is the Berlin date, so a 1-day margin
    on the UTC date never drops a row, while BigQuery still skips all older daily partitions."""
    from datetime import timedelta
    return (ts - timedelta(days=1)).date()


def day_ceil(ts):
    from datetime import timedelta
    return (ts + timedelta(days=1)).date()


# Numeric conditions offered as range sliders: label -> (column, min, max, step)
RANGE_COLS = {
    "Tool wear (min)":         ("tool_wear_min", 0.0, 260.0, 5.0),
    "Torque (Nm)":             ("torque_nm", 0.0, 80.0, 1.0),
    "Rotational speed (rpm)":  ("rotational_speed_rpm", 1100.0, 2900.0, 50.0),
}


@dataclass
class Filters:
    start: date | None = None              # cycle_date >= start
    end: date | None = None                # cycle_date <= end
    since: datetime | None = None          # cycle_ts  >= since (for "last 24 hours")
    until: datetime | None = None          # cycle_ts  <  until (previous-period comparison)
    product_types: list = field(default_factory=list)
    lines: list = field(default_factory=list)
    machines: list = field(default_factory=list)
    shifts: list = field(default_factory=list)
    risk_levels: list = field(default_factory=list)
    sources: list = field(default_factory=list)
    ranges: dict = field(default_factory=dict)   # numeric conditions: {RANGE_COLS key: (low, high)}

    def where(self, skip_time=False):
        """-> (SQL WHERE clause, parameters). Only parameters, never values, go into the SQL."""
        parts, params = ["TRUE"], {}
        if not skip_time:
            if self.start:
                parts.append("cycle_date >= @f_start"); params["f_start"] = self.start
            if self.end:
                parts.append("cycle_date <= @f_end"); params["f_end"] = self.end
            if self.since:
                parts.append("cycle_ts >= @f_since"); params["f_since"] = _ts(self.since)
                # same window on the partition column -> BigQuery reads only the recent daily partitions
                parts.append("cycle_date >= @f_since_d"); params["f_since_d"] = day_floor(self.since)
            if self.until:
                parts.append("cycle_ts < @f_until"); params["f_until"] = _ts(self.until)
                parts.append("cycle_date <= @f_until_d"); params["f_until_d"] = day_ceil(self.until)
        for attr, col in [("product_types", "product_type"), ("lines", "line_name"),
                          ("machines", "machine_id"), ("shifts", "shift"),
                          ("risk_levels", "risk_level"), ("sources", "source")]:
            values = getattr(self, attr)
            if values:
                p = f"f_{attr}"
                parts.append(in_list(col, p)); params[p] = list(values)
        for i, (key, (lo, hi)) in enumerate(sorted(self.ranges.items())):
            col = RANGE_COLS[key][0]                 # whitelisted column name, values are parameters
            parts.append(f"{col} BETWEEN @r{i}_lo AND @r{i}_hi")
            params[f"r{i}_lo"], params[f"r{i}_hi"] = float(lo), float(hi)
        return " AND ".join(parts), params


    def previous(self):
        """Same filters, shifted to the period of equal length just before (for "vs previous")."""
        from dataclasses import replace
        from datetime import timedelta
        if self.since:
            end = self.until or datetime.now(self.since.tzinfo)
            return replace(self, since=self.since - (end - self.since), until=self.since)
        if self.start and self.end:
            days = (self.end - self.start).days + 1
            return replace(self, start=self.start - timedelta(days=days),
                           end=self.start - timedelta(days=1))
        return None


# ------------------------------------------------------------ query builders
def explore_sql(metric, dimension, filters, split=None, metric2=None, top_n=None):
    """The dynamic query behind the Explore page."""
    m_sql = METRICS[metric][0]
    d_sql, d_sort, d_time = DIMENSIONS[dimension]
    where, params = filters.where()
    select = [f"{d_sql} AS dim"]
    group = ["dim"]
    if split:
        select.append(f"{DIMENSIONS[split][0]} AS split"); group.append("split")
    select.append(f"{m_sql} AS value")
    if metric2:
        select.append(f"{METRICS[metric2][0]} AS value2")
    select.append("COUNT(*) AS cycles")
    order = f"{d_sort}" if d_sort else "value DESC"
    if split:
        order += ", split"
    sql = (f"SELECT {', '.join(select)}\nFROM {VIEW}\nWHERE {where}\n"
           f"GROUP BY {', '.join(group)}\nORDER BY {order}")
    if top_n and not split and not d_time:
        sql += "\nLIMIT @top_n"; params["top_n"] = int(top_n)
    return sql, params


METRIC_ALIASES = {f"m{i}": name for i, name in enumerate(METRICS)}


def all_metrics_sql(key_sql, filters, extra_where=None, extra_params=None, skip_time=False):
    """Every metric at once, grouped by key_sql (Overview, Drill-down, Compare).
    Columns come back as m0..mN; metrics_frame() renames them to the display names."""
    where, params = filters.where(skip_time=skip_time)
    if extra_where:
        where += f" AND {extra_where}"; params.update(extra_params or {})
    cols = ",\n  ".join(f"{expr} AS m{i}" for i, (expr, _, _) in enumerate(METRICS.values()))
    return (f"SELECT {key_sql} AS entity,\n  {cols}\nFROM {VIEW}\nWHERE {where}\n"
            f"GROUP BY entity ORDER BY entity"), params


def metrics_frame(df):
    return df.rename(columns=METRIC_ALIASES)


# ------------------------------------------------------------------ backends
_bq = None
_duck = None


def run(sql, params=None):
    """Execute a parameterised query on the active backend -> pandas DataFrame."""
    params = params or {}
    if BACKEND == "bigquery":
        return _run_bigquery(sql, params)
    return _run_duckdb(sql, params)


def _bq_param(name, value):
    from google.cloud import bigquery as bq
    if isinstance(value, list):
        return bq.ArrayQueryParameter(name, "STRING", [str(v) for v in value])
    if isinstance(value, datetime):
        return bq.ScalarQueryParameter(name, "TIMESTAMP", value)
    if isinstance(value, date):
        return bq.ScalarQueryParameter(name, "DATE", value)
    if isinstance(value, bool):
        return bq.ScalarQueryParameter(name, "BOOL", value)
    if isinstance(value, int):
        return bq.ScalarQueryParameter(name, "INT64", value)
    if isinstance(value, float):
        return bq.ScalarQueryParameter(name, "FLOAT64", value)
    return bq.ScalarQueryParameter(name, "STRING", str(value))


def _run_bigquery(sql, params):
    global _bq
    from google.cloud import bigquery as bq
    if _bq is None:
        _bq = bq.Client(project=PROJECT)
    cfg = bq.QueryJobConfig(query_parameters=[_bq_param(k, v) for k, v in params.items()],
                            maximum_bytes_billed=MAX_BYTES_BILLED, use_query_cache=True)
    return _bq.query(sql, job_config=cfg).result().to_dataframe()


def _run_duckdb(sql, params):
    con = _duck_connection()
    used = set(re.findall(r"@(\w+)", sql))
    sql = re.sub(r"@(\w+)", r"$\1", sql)
    return con.execute(sql, {k: v for k, v in params.items() if k in used}).df()


def _duck_connection():
    """Local test copy: the curated Parquet + a few simulated streamed rows, same view."""
    global _duck
    if _duck is not None:
        return _duck
    import duckdb
    d = os.environ.get("DATA_DIR", "output/curated").rstrip("/")
    con = duckdb.connect()
    for t in ["fact_machine_cycle", "dim_machine", "dim_date", "dim_product_type",
              "dim_failure_mode", "dim_wear_band"]:
        con.execute(f"CREATE VIEW {t}_src AS SELECT * FROM read_parquet('{d}/{t}/*.parquet')")
    stream = _local_stream_rows()
    con.register("stream_df", stream)
    con.execute("""CREATE TABLE fact AS
        SELECT *, CAST(NULL AS VARCHAR) AS event_id FROM fact_machine_cycle_src
        UNION ALL BY NAME SELECT * FROM stream_df""")
    con.execute("""CREATE VIEW v_cycle_enriched AS SELECT
        f.cycle_id, f.cycle_ts, f.cycle_date, f.shift,
        d.year, d.quarter, d.month, d.month_name, d.year_month, d.iso_week,
        d.day_of_week, d.day_name, d.is_weekend,
        f.machine_id, m.line_id, m.line_name, m.hall, m.install_date,
        f.product_serial, f.product_type, p.quality_level,
        f.air_temp_c, f.process_temp_c, f.temp_diff_k, f.rotational_speed_rpm, f.torque_nm,
        f.power_w, f.tool_wear_min, f.strain_pct_of_limit,
        f.wear_band_id, w.wear_band_label, w.maintenance_stage,
        f.is_failure, f.failure_mode_code, fm.failure_mode_name, fm.category AS failure_category,
        f.is_anomaly, f.risk_level, f.label_issue,
        f.heat_risk_flag, f.power_risk_flag, f.overstrain_risk_flag, f.tool_wear_risk_flag,
        f.statistical_outlier_flag,
        CASE WHEN f.event_id IS NULL THEN 'BATCH' ELSE 'STREAM' END AS source,
        f.event_id, f.loaded_at
      FROM fact f
      LEFT JOIN dim_machine_src m ON f.machine_id = m.machine_id
      LEFT JOIN dim_date_src d ON f.cycle_date = d.date
      LEFT JOIN dim_product_type_src p ON f.product_type = p.product_type
      LEFT JOIN dim_failure_mode_src fm ON f.failure_mode_code = fm.failure_mode_code
      LEFT JOIN dim_wear_band_src w ON f.wear_band_id = w.wear_band_id""")
    # local stand-in for the table that POST /summary writes every day at 08:00
    con.execute("""CREATE VIEW daily_machine_summary AS SELECT cycle_date AS summary_date,
        COUNT(*) AS total_cycles, SUM(is_failure) AS total_failures,
        ROUND(100 * AVG(is_failure), 2) AS failure_rate_pct,
        COUNT(*) FILTER (WHERE risk_level = 'HIGH') AS high_risk_cycles,
        SUM(CAST(is_anomaly AS INT)) AS anomalies, now() AS computed_at
      FROM v_cycle_enriched GROUP BY cycle_date""")
    _duck = con
    return con


def _local_stream_rows(n=60):
    """Simulated 'last 10 hours' of streamed events, made with the real generator rules."""
    import random
    import sys
    from datetime import timedelta, timezone
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "streaming"))
    import ai4i_rules
    import duckdb
    d = os.environ.get("DATA_DIR", "output/curated").rstrip("/")
    base = duckdb.sql(f"""SELECT product_serial, product_type, air_temp_k, process_temp_k,
        rotational_speed_rpm, torque_nm, tool_wear_min, machine_failure_raw, twf, hdf, pwf, osf, rnf
        FROM read_parquet('{d}/fact_machine_cycle/*.parquet')""").df().to_dict("records")
    random.seed(9)
    now = datetime.now(timezone.utc)
    rows = []
    for i in range(n):
        ev = ai4i_rules.simulate_event(random.choice(base), 10001 + i)
        ts = (now - timedelta(minutes=10 * (n - i))).isoformat(timespec="milliseconds")
        ev["event_ts"] = ts
        ev["machine_id"] = None
        ai4i_rules.enrich(ev)
        rows.append(ev)
    df = pd.DataFrame(rows)
    df["cycle_ts"] = pd.to_datetime(df["cycle_ts"], utc=True).dt.tz_localize(None)
    df["event_ts"] = pd.to_datetime(df["event_ts"], utc=True).dt.tz_localize(None)
    df["cycle_date"] = pd.to_datetime(df["cycle_date"]).dt.date
    df["loaded_at"] = df["cycle_ts"]
    return df
