"""Industrial Predictive Maintenance dashboard.

Streamlit on Cloud Run, reading LIVE from BigQuery view ai4i_warehouse.v_cycle_enriched.
Nothing is hardcoded: every number and chart is a query on the warehouse (cached 60 s).

Pages
  Overview    KPI tiles vs previous period, health gauge, trend, shift x weekday heatmap, failure modes
  Explore     user picks metric, dimension, split, filters, time range and chart type -> dynamic SQL
  Drill-down  plant -> production line -> machine -> individual cycles (click a bar to go deeper)
  Compare     two machines / lines / product qualities / time periods side by side
  Live        newest streamed events, auto-refresh every 30 s

Local test (no cloud):  cd dashboard && DASHBOARD_BACKEND=duckdb DATA_DIR=../output/curated streamlit run app.py
"""
from datetime import date, datetime, timedelta, timezone

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

import data as D
import theme as T

st.set_page_config(page_title="Group 9 · Predictive Maintenance", page_icon="⚙️", layout="wide")
st.markdown(T.CSS, unsafe_allow_html=True)
BERLIN = "Europe/Berlin"
CACHE_TTL = 60


# ======================================================================= helpers
@st.cache_data(ttl=CACHE_TTL, show_spinner=False)
def q(sql, params):
    return D.run(sql, params)


def qm(sql, params):
    return D.metrics_frame(q(sql, params))


@st.cache_data(ttl=600, show_spinner=False)
def meta():
    machines = q(f"SELECT DISTINCT line_name, machine_id, product_type FROM {D.VIEW} "
                 f"ORDER BY line_name, machine_id", {})
    bounds = q(f"SELECT MIN(cycle_date) AS lo, MAX(cycle_date) AS hi FROM {D.VIEW}", {})
    return machines, bounds.iloc[0]["lo"], bounds.iloc[0]["hi"]


def berlin(series):
    s = pd.to_datetime(series)
    if s.dt.tz is None:
        s = s.dt.tz_localize("UTC")
    return s.dt.tz_convert(BERLIN)


def fmt(metric, v):
    if v is None or pd.isna(v):
        return "–"
    f = D.METRICS[metric][1]
    out = format(float(v), f)
    return out + ("%" if "(%)" in metric else "")


def card(key):
    """A Corbel card: key prefix card_ = white, stone_ = grey, dark_ = black."""
    return st.container(key=key)


def card_title(title, sub=""):
    st.markdown(f'<div class="cb-card-title">{title}</div>'
                + (f'<div class="cb-card-sub">{sub}</div>' if sub else ""), unsafe_allow_html=True)


def chart(fig, key=None, **kw):
    return st.plotly_chart(fig, width="stretch", config={"displayModeBar": False}, key=key, theme=None, **kw)


def show_sql(sql, params):
    with st.expander("SQL sent to BigQuery"):
        st.code(sql, language="sql")
        if params:
            st.caption("Parameters: " + ", ".join(f"@{k} = {v}" for k, v in params.items()))


# ======================================================================= header
machines_df, d_lo, d_hi = meta()
now = datetime.now(timezone.utc)
live_n = int(q(f"SELECT COUNT(*) AS n FROM {D.VIEW} WHERE source = 'STREAM' AND cycle_ts >= @t "
               f"AND cycle_date >= @td",
               {"t": D._ts(now - timedelta(hours=1)), "td": D.day_floor(now)}).iloc[0]["n"])

h1, h2, h3 = st.columns([2.2, 5, 2.2], vertical_alignment="center")
with h1:
    st.markdown('<div class="cb-brand"><div class="cb-logo">G9</div><div><b>Group 9 Plant</b>'
                '<span>50 machines · 5 lines · 2 halls</span></div></div>', unsafe_allow_html=True)
with h2:
    page = st.segmented_control("Page", ["Overview", "Explore", "Drill-down", "Compare", "Live"],
                                default="Overview", key="page", label_visibility="collapsed") or "Overview"
with h3:
    st.markdown(f'<div class="cb-live"><span class="cb-dot {"on" if live_n else ""}"></span>'
                f'<b>{live_n}</b> events in the last hour</div>', unsafe_allow_html=True)

TITLES = {"Overview": ("Dashboard", "Machine health across the whole plant"),
          "Explore": ("Explore", "Build any view: pick a metric, a dimension, filters and a chart"),
          "Drill-down": ("Drill-down", "Plant → production line → machine → individual cycles"),
          "Compare": ("Compare", "Two machines, lines, product qualities or periods side by side"),
          "Live": ("Live feed", "New machine cycles arriving through Pub/Sub, refreshed every 30 s")}
st.markdown(f'<div class="cb-title">{TITLES[page][0]}</div><div class="cb-sub">{TITLES[page][1]}</div>',
            unsafe_allow_html=True)

# ----------------------------------------------------------------- global filters
RANGES = ["All", "Sep–Nov", "30 days", "7 days", "24 h", "Custom"]
f1, f2, f3 = st.columns([4.2, 3, 2.4], vertical_alignment="center")
with f1:
    rng = st.segmented_control("Time range", RANGES, default="All", key="rng",
                               label_visibility="collapsed") or "All"
filters = D.Filters()
if rng == "Sep–Nov":
    filters.start, filters.end = date(2026, 9, 1), date(2026, 11, 30)
elif rng == "30 days":
    filters.since = now - timedelta(days=30)
elif rng == "7 days":
    filters.since = now - timedelta(days=7)
elif rng == "24 h":
    filters.since = now - timedelta(hours=24)
elif rng == "Custom":
    with f2:
        picked = st.date_input("Dates", value=(d_lo, d_hi), min_value=d_lo, max_value=d_hi,
                               label_visibility="collapsed")
    if isinstance(picked, (list, tuple)) and len(picked) == 2:
        filters.start, filters.end = picked

with f3:
    with st.popover("⚲  Filters", width="stretch"):
        filters.product_types = st.multiselect("Product quality", ["L", "M", "H"],
                                               format_func={"L": "Low (L)", "M": "Medium (M)", "H": "High (H)"}.get,
                                               key="f_pt")
        filters.lines = st.multiselect("Production line", sorted(machines_df["line_name"].dropna().unique()),
                                       key="f_line")
        m_opts = machines_df
        if filters.lines:
            m_opts = m_opts[m_opts["line_name"].isin(filters.lines)]
        if filters.product_types:
            m_opts = m_opts[m_opts["product_type"].isin(filters.product_types)]
        filters.machines = st.multiselect("Machine", m_opts["machine_id"].tolist(), key="f_m")
        filters.shifts = st.multiselect("Shift", ["MORNING", "AFTERNOON", "NIGHT"], key="f_sh")
        filters.risk_levels = st.multiselect("Risk level", ["LOW", "MEDIUM", "HIGH"], key="f_rk")
        filters.sources = st.multiselect("Data source", ["BATCH", "STREAM"], key="f_src",
                                         help="BATCH = historical load (Spark), STREAM = live events (Pub/Sub)")
        st.caption("Conditions on sensor values (sent as query parameters)")
        for lbl, (col, lo, hi, step) in D.RANGE_COLS.items():
            v = st.slider(lbl, lo, hi, (lo, hi), step=step, key=f"f_r_{col}")
            if tuple(v) != (lo, hi):
                filters.ranges[lbl] = tuple(v)
n_active = sum(bool(x) for x in [filters.product_types, filters.lines, filters.machines,
                                  filters.shifts, filters.risk_levels, filters.sources]) + len(filters.ranges)
if rng != "Custom":
    with f2:
        label = {"All": f"{d_lo:%d %b} – {d_hi:%d %b %Y}", "Sep–Nov": "1 Sep – 30 Nov 2026 (history)",
                 "30 days": "Last 30 days", "7 days": "Last 7 days", "24 h": "Last 24 hours"}[rng]
        st.markdown(f'<div class="cb-period">🕒 {label}'
                    f'{f" · {n_active} filter(s) on" if n_active else ""}</div>', unsafe_allow_html=True)


# ======================================================================= pages
def page_overview():
    @st.fragment(run_every=CACHE_TTL)
    def kpis():
        cur = qm(*D.all_metrics_sql("'all'", filters))
        prev_f = filters.previous()
        prev = qm(*D.all_metrics_sql("'all'", prev_f)) if prev_f else None
        span = (now - filters.since) if filters.since else (
            (filters.end - filters.start) if filters.start else (d_hi - d_lo))
        span_days = span.days if hasattr(span, "days") else span
        grain = "Hour" if span_days <= 2 else "Day" if span_days <= 45 else "Week"
        series = qm(*D.all_metrics_sql(D.DIMENSIONS[grain][0], filters))
        tiles = [("Cycles", True, False, "bars", "All machine cycles"),
                 ("Failure rate (%)", False, True, "line", "Failures ÷ cycles"),
                 ("High-risk cycles", False, False, "line", "Breached a physical limit"),
                 ("Anomalies", False, False, "bars", "Rule breach or 3σ outlier")]
        cols = st.columns(4, gap="small")
        for i, (m, good_up, pts, kind, foot) in enumerate(tiles):
            c = cur.iloc[0][m] if len(cur) else None
            p = prev.iloc[0][m] if prev is not None and len(prev) else None
            color = "#F2F2EE" if i == 0 else T.INK
            with cols[i]:
                st.markdown(T.kpi_tile(i, m, fmt(m, c), T.delta_badge(c, p, good_up, pts), foot,
                                       T.sparkline_svg(series[m].tolist() if len(series) else [], color, kind)),
                            unsafe_allow_html=True)
    kpis()
    st.write("")

    base = qm(*D.all_metrics_sql("'all'", filters))
    left, right = st.columns([1, 1.9], gap="small")
    with left, card("dark_gauge"):
        low_share = 0.0
        if len(base) and base.iloc[0]["Cycles"]:
            r = q(f"SELECT AVG(CASE WHEN risk_level = 'LOW' THEN 1 ELSE 0 END) AS s FROM {D.VIEW} "
                  f"WHERE {filters.where()[0]}", filters.where()[1])
            low_share = float(r.iloc[0]["s"] or 0) * 100
        chart(T.gauge(low_share, "Plant health · cycles in the safe zone"), key="g")
        hr = base.iloc[0]["High-risk cycles"] if len(base) else 0
        fr = base.iloc[0]["Failure rate (%)"] if len(base) else 0
        verdict = "Healthy" if low_share >= 80 else "Watch closely" if low_share >= 65 else "Action needed"
        st.markdown(f"**{verdict}**  \n{fmt('High-risk cycles', hr)} high-risk cycles, failure rate "
                    f"{fmt('Failure rate (%)', fr)}. Tool wear is the main driver – see Explore → Tool wear band.")
    with right, card("card_trend"):
        grain = "Hour" if rng == "24 h" else "Day" if rng in ("7 days", "30 days") else "Week"
        tm = st.segmented_control("Metric", ["Failures", "Failure rate (%)", "Cycles", "High-risk cycles"],
                                  default="Failures", key="ov_m", label_visibility="collapsed") or "Failures"
        sql, params = D.explore_sql(tm, grain, filters)
        df = q(sql, params)
        card_title(f"{tm} by {grain.lower()}", f"{len(df)} {grain.lower()}s · darkest bar = peak")
        if len(df):
            x = berlin(df["dim"]).dt.strftime("%d %b %H:%M") if grain == "Hour" else pd.to_datetime(df["dim"]).dt.strftime("%d %b")
            chart(T.corbel_bars(x, df["value"], fmt=D.METRICS[tm][1].replace(",", "") or ".0f"), key="trend")

    a, b = st.columns([1.9, 1], gap="small")
    with a, card("card_heat"):
        card_title("Failure rate by shift and weekday", "Darker = more failures per 100 cycles")
        hm = q(f"SELECT shift, day_name, MIN(day_of_week) AS dow, ROUND(100 * AVG(is_failure), 2) AS rate, "
               f"COUNT(*) AS n FROM {D.VIEW} WHERE {filters.where()[0]} GROUP BY shift, day_name",
               filters.where()[1])
        if len(hm):
            pv = hm.pivot_table(index="shift", columns="day_name", values="rate")
            order = hm.drop_duplicates("day_name").sort_values("dow")["day_name"].tolist()
            pv = pv.reindex(index=[s for s in ["MORNING", "AFTERNOON", "NIGHT"] if s in pv.index], columns=order)
            fig = go.Figure(go.Heatmap(z=pv.values, x=[d[:3] for d in pv.columns], y=pv.index.str.title(),
                                       colorscale=[[0, "#E4E4DF"], [0.5, "#8A8A83"], [1, T.INK]],
                                       xgap=6, ygap=6, texttemplate="%{z:.1f}", showscale=False,
                                       hovertemplate="%{y} · %{x}<br>failure rate %{z:.2f}%<extra></extra>"))
            fig.update_layout(height=250)
            fig.update_yaxes(autorange="reversed")
            chart(fig, key="heat")
    with b, card("card_modes"):
        card_title("Failure modes", "Which cause, share of failures")
        fm = q(f"SELECT failure_mode_name AS mode, COUNT(*) AS n FROM {D.VIEW} WHERE {filters.where()[0]} "
               f"AND is_failure = 1 GROUP BY mode ORDER BY n DESC", filters.where()[1])
        if len(fm):
            fig = go.Figure(go.Pie(labels=fm["mode"], values=fm["n"], hole=0.62, sort=False,
                                   marker=dict(colors=T.GREYS + ["#EFEFEA"] * 5, line=dict(color=T.PAPER, width=3)),
                                   textinfo="none", hovertemplate="%{label}<br>%{value} failures (%{percent})<extra></extra>"))
            fig.update_layout(height=250, showlegend=True,
                              legend=dict(orientation="v", x=1, y=0.5, font=dict(size=11)),
                              annotations=[dict(text=f"<b>{int(fm['n'].sum())}</b><br>failures",
                                                showarrow=False, font=dict(size=15))])
            chart(fig, key="modes")
        else:
            st.caption("No failures in this selection.")

    with card("card_daily"):
        card_title("Daily plant summary (automation)",
                   "Written every day at 08:00 by Cloud Scheduler → POST /summary → daily_machine_summary")
        ds = q(f"SELECT summary_date, total_cycles, total_failures, failure_rate_pct, high_risk_cycles, "
               f"anomalies, computed_at FROM {D.SUMMARY} ORDER BY summary_date DESC LIMIT 14", {})
        if len(ds):
            ds.columns = ["Day", "Cycles", "Failures", "Failure rate (%)", "High-risk", "Anomalies", "Computed at"]
            st.dataframe(ds, hide_index=True, width="stretch")
        else:
            st.caption("No summary rows yet.")


def page_explore():
    with card("card_controls"):
        c = st.columns([1.3, 1.3, 1.2, 1.2, 0.8])
        metric = c[0].selectbox("Metric", list(D.METRICS), index=2, key="ex_m")
        dim = c[1].selectbox("Dimension (x-axis)", [d for d in D.DIMENSIONS if d != "Hour"], index=5, key="ex_d")
        split = c[2].selectbox("Split by (colour)", ["None"] + [d for d in D.DIMENSIONS
                               if d not in ("Hour", "Day", "Week", "Month", dim)], key="ex_s")
        kind = c[3].selectbox("Chart type", ["Bar", "Line", "Area", "Scatter", "Heatmap", "Donut", "Table"],
                              key="ex_k")
        top = c[4].number_input("Top N", 3, 50, 15, key="ex_n",
                                help="Only for many-valued dimensions without a split, e.g. Machine")
        metric2 = None
        if kind == "Scatter":
            metric2 = st.selectbox("Second metric (y-axis) – each dot is one value of the dimension",
                                   [m for m in D.METRICS if m != metric], index=1, key="ex_m2")
    split = None if split == "None" else split
    if kind == "Heatmap" and not split:
        st.info("A heatmap needs a second dimension – choose one under **Split by**.")
        return
    if kind == "Donut" and not D.METRICS[metric][2]:
        st.info(f"A donut shows parts of a whole, so it only works for counts. **{metric}** is an average "
                f"or a rate – pick Bar instead, or a count metric such as Failures.")
        return

    sql, params = D.explore_sql(metric, dim, filters, split, metric2, top)
    df = q(sql, params)
    with card("card_result"):
        card_title(f"{metric} by {dim.lower()}" + (f", split by {split.lower()}" if split else ""),
                   f"{len(df)} rows · {int(df['cycles'].sum()) if len(df) else 0:,} cycles · live BigQuery result")
        if df.empty:
            st.warning("No data for this selection – widen the time range or remove filters.")
            return
        if D.DIMENSIONS[dim][2]:
            df["dim"] = pd.to_datetime(df["dim"])
        else:
            df["dim"] = df["dim"].astype(str)
        f_ = D.METRICS[metric][1]
        labels = {"dim": dim, "value": metric, "split": split or "", "value2": metric2 or "", "cycles": "Cycles"}
        if kind == "Bar" and not split:
            x = df["dim"].dt.strftime("%d %b %Y") if D.DIMENSIONS[dim][2] else df["dim"]
            fig = T.corbel_bars(x, df["value"], fmt=f_.replace(",", "") or ".0f", height=420)
        elif kind == "Bar":
            fig = px.bar(df, x="dim", y="value", color="split", barmode="group", labels=labels)
            fig.update_traces(marker_cornerradius=8)
        elif kind == "Line":
            fig = px.line(df, x="dim", y="value", color="split" if split else None, markers=True, labels=labels)
            fig.update_traces(line_width=2.5)
        elif kind == "Area":
            fig = px.area(df, x="dim", y="value", color="split" if split else None, labels=labels)
        elif kind == "Scatter":
            fig = px.scatter(df, x="value", y="value2", size="cycles", hover_name="dim",
                             color="split" if split else None, labels=labels, size_max=40)
            fig.update_traces(marker=dict(line=dict(width=1, color=T.PAPER)))
        elif kind == "Heatmap":
            pv = df.pivot_table(index="split", columns="dim", values="value", sort=False)
            fig = px.imshow(pv, text_auto=f_.replace(",", ""), aspect="auto",
                            color_continuous_scale=[[0, "#E4E4DF"], [0.5, "#8A8A83"], [1, T.INK]],
                            labels=dict(x=dim, y=split, color=metric))
            fig.update_traces(xgap=4, ygap=4)
        elif kind == "Donut":
            fig = go.Figure(go.Pie(labels=df["dim"], values=df["value"], hole=0.6,
                                   marker=dict(colors=T.GREYS * 10, line=dict(color=T.PAPER, width=3))))
        else:
            fig = None
        if fig is not None:
            if kind not in ("Bar",) or split:
                fig.update_layout(height=420)
            chart(fig, key="explore_chart")
        else:
            st.dataframe(df.rename(columns=labels), width="stretch", hide_index=True)
        d1, d2 = st.columns([4, 1])
        with d1:
            show_sql(sql, params)
        d2.download_button("Export CSV", df.to_csv(index=False).encode(), "group9_explore.csv", "text/csv",
                           width="stretch")


def page_drill():
    ss = st.session_state
    ss.setdefault("dl_line", None); ss.setdefault("dl_machine", None); ss.setdefault("dl_nonce", 0)

    def go_to(line=None, machine=None):
        ss.dl_line, ss.dl_machine = line, machine
        ss.dl_nonce += 1
        st.rerun()

    metric = st.segmented_control("Metric", ["Failure rate (%)", "Failures", "High-risk cycles", "Cycles",
                                             "Avg tool wear (min)"], default="Failure rate (%)", key="dl_m",
                                  label_visibility="collapsed") or "Failure rate (%)"
    crumbs = ["Plant"] + [x for x in (ss.dl_line, ss.dl_machine) if x]
    b = st.columns([6, 1, 1], vertical_alignment="center")
    b[0].markdown('<div class="crumb">' + " › ".join(
        f"<b>{c}</b>" if i == len(crumbs) - 1 else c for i, c in enumerate(crumbs)) + "</div>",
        unsafe_allow_html=True)
    if ss.dl_line and b[1].button("↑ Up", width="stretch"):
        go_to(ss.dl_line if ss.dl_machine else None)
    if ss.dl_line and b[2].button("⟲ Plant", width="stretch"):
        go_to()
    f_ = D.METRICS[metric][1].replace(",", "") or ".0f"

    if not ss.dl_line:                                     # level 0: lines
        df = qm(*D.all_metrics_sql("line_name", filters))
        with card("card_l0"):
            card_title(f"{metric} per production line", "Click a bar to open that line")
            ev = chart(T.corbel_bars(df["entity"], df[metric], fmt=f_), key=f"l0_{ss.dl_nonce}",
                       on_select="rerun", selection_mode="points")
            st.dataframe(df[["entity", "Cycles", "Failures", "Failure rate (%)", "High-risk cycles"]]
                         .rename(columns={"entity": "Line"}), width="stretch", hide_index=True)
        if ev and ev.selection and ev.selection.points:
            go_to(ev.selection.points[0]["x"])
        pick = st.selectbox("…or choose a line", [""] + df["entity"].tolist(), key=f"l0s_{ss.dl_nonce}")
        if pick:
            go_to(pick)

    elif not ss.dl_machine:                                # level 1: machines of a line
        df = qm(*D.all_metrics_sql("machine_id", filters, "line_name = @dl_line", {"dl_line": ss.dl_line}))
        with card("card_l1"):
            card_title(f"{metric} per machine · {ss.dl_line}", "Click a machine to see its cycles")
            ev = chart(T.corbel_bars(df["entity"], df[metric], fmt=f_), key=f"l1_{ss.dl_nonce}",
                       on_select="rerun", selection_mode="points")
            st.dataframe(df[["entity", "Cycles", "Failures", "Failure rate (%)", "High-risk cycles",
                             "Avg tool wear (min)"]].rename(columns={"entity": "Machine"}),
                         width="stretch", hide_index=True)
        if ev and ev.selection and ev.selection.points:
            go_to(ss.dl_line, ev.selection.points[0]["x"])
        pick = st.selectbox("…or choose a machine", [""] + df["entity"].tolist(), key=f"l1s_{ss.dl_nonce}")
        if pick:
            go_to(ss.dl_line, pick)

    else:                                                  # level 2: one machine's cycles
        mid = ss.dl_machine
        k = qm(*D.all_metrics_sql("machine_id", filters, "machine_id = @dl_m", {"dl_m": mid}))
        info = machines_df[machines_df["machine_id"] == mid]
        cols = st.columns(4, gap="small")
        for i, m in enumerate(["Cycles", "Failure rate (%)", "High-risk cycles", "Avg tool wear (min)"]):
            cols[i].markdown(T.kpi_tile(i, m, fmt(m, k.iloc[0][m] if len(k) else None),
                                        f'<span>{mid} · type {info["product_type"].iloc[0] if len(info) else ""}</span>',
                                        "this machine, current filters"), unsafe_allow_html=True)
        where, params = filters.where()
        cyc = q(f"SELECT cycle_id, cycle_ts, shift, product_serial, tool_wear_min, torque_nm, power_w, "
                f"temp_diff_k, strain_pct_of_limit, risk_level, is_failure, failure_mode_name, source "
                f"FROM {D.VIEW} WHERE {where} AND machine_id = @dl_m ORDER BY cycle_ts DESC LIMIT 500",
                {**params, "dl_m": mid})
        st.write("")
        with card("card_l2"):
            y = st.segmented_control("Measurement", ["tool_wear_min", "torque_nm", "power_w", "temp_diff_k",
                                                     "strain_pct_of_limit"], default="tool_wear_min",
                                     key="dl_y", label_visibility="collapsed") or "tool_wear_min"
            card_title(f"Every cycle of {mid}", "Colour = risk level · ✕ = failure")
            if len(cyc):
                cyc["time"] = berlin(cyc["cycle_ts"])
                fig = go.Figure()
                for lvl in ["LOW", "MEDIUM", "HIGH"]:
                    s = cyc[(cyc["risk_level"] == lvl) & (cyc["is_failure"] == 0)]
                    fig.add_scatter(x=s["time"], y=s[y], mode="markers", name=lvl.title(),
                                    marker=dict(color=T.RISK_COLORS[lvl], size=8))
                s = cyc[cyc["is_failure"] == 1]
                fig.add_scatter(x=s["time"], y=s[y], mode="markers", name="Failure",
                                marker=dict(color=T.RED, size=13, symbol="x-thin", line=dict(width=3, color=T.RED)),
                                text=s["failure_mode_name"], hovertemplate="%{text}<br>%{y}<extra></extra>")
                fig.update_layout(height=380, yaxis_title=y)
                chart(fig, key="l2_scatter")
                show = cyc.drop(columns=["cycle_ts"]).rename(columns={"time": "time (Berlin)"})
                show["time (Berlin)"] = show["time (Berlin)"].dt.strftime("%d %b %Y %H:%M")
                st.dataframe(show, width="stretch", hide_index=True, height=300)


def page_compare():
    mode = st.segmented_control("Compare", ["Machines", "Lines", "Product quality", "Periods"],
                                default="Machines", key="cmp_mode", label_visibility="collapsed") or "Machines"
    if mode == "Periods":
        c = st.columns(2)
        pa = c[0].date_input("Period A", (date(2026, 9, 1), date(2026, 9, 30)), min_value=d_lo, max_value=d_hi,
                             key="pa")
        pb = c[1].date_input("Period B", (date(2026, 10, 1), date(2026, 10, 31)), min_value=d_lo,
                             max_value=d_hi, key="pb")
        if not (isinstance(pa, tuple) and len(pa) == 2 and isinstance(pb, tuple) and len(pb) == 2):
            st.info("Pick a start and an end date for both periods.")
            return
        frames = []
        for name, (s, e) in [("A", pa), ("B", pb)]:
            df = qm(*D.all_metrics_sql(f"'{name}'", filters, "cycle_date BETWEEN @ps AND @pe",
                                       {"ps": s, "pe": e}, skip_time=True))
            frames.append(df)
        res = pd.concat(frames)
        a_name, b_name = f"{pa[0]:%d %b} – {pa[1]:%d %b}", f"{pb[0]:%d %b} – {pb[1]:%d %b}"
        res["entity"] = res["entity"].map({"A": a_name, "B": b_name})
        trend = None
    else:
        key_col, dim, opts = {
            "Machines": ("machine_id", "Machine", machines_df["machine_id"].tolist()),
            "Lines": ("line_name", "Production line", sorted(machines_df["line_name"].unique())),
            "Product quality": ("product_type", "Product quality", ["L", "M", "H"]),
        }[mode]
        c = st.columns(2)
        a_name = c[0].selectbox("A", opts, index=0, key=f"ca_{mode}")
        b_name = c[1].selectbox("B", opts, index=min(1, len(opts) - 1) if mode != "Machines" else
                                opts.index("MC-L02") if "MC-L02" in opts else 1, key=f"cb_{mode}")
        res = qm(*D.all_metrics_sql(key_col, filters, D.in_list(key_col, "cmp"), {"cmp": [a_name, b_name]}))
        trend = (key_col, dim)
    if len(res) < 2:
        st.warning("One side has no data for the current filters.")
        return
    A, B = res[res["entity"] == a_name].iloc[0], res[res["entity"] == b_name].iloc[0]

    head = ["Cycles", "Failure rate (%)", "High-risk share (%)", "Avg tool wear (min)"]
    left, right = st.columns(2, gap="small")
    for col, row, name, k in [(left, A, a_name, "dark_a"), (right, B, b_name, "card_b")]:
        with col, card(k):
            st.markdown(f"### {name}")
            cc = st.columns(4)
            for j, m in enumerate(head):
                cc[j].metric(m, fmt(m, row[m]))
    st.write("")
    with card("card_cmp_table"):
        card_title("Every metric, side by side", "Difference = B − A")
        rows = []
        for m in D.METRICS:
            a, b = A[m], B[m]
            rows.append({"Metric": m, str(a_name): fmt(m, a), str(b_name): fmt(m, b),
                         "Difference": fmt(m, (b or 0) - (a or 0)) if a is not None and b is not None else "–",
                         "Change": f"{((b - a) / a * 100):+.1f}%" if a else "–"})
        st.dataframe(pd.DataFrame(rows), width="stretch", hide_index=True)
    if trend:
        key_col, dim = trend
        tm = st.segmented_control("Trend metric", ["Failure rate (%)", "Failures", "Cycles", "Avg tool wear (min)"],
                                  default="Failure rate (%)", key="cmp_tm", label_visibility="collapsed")
        tm = tm or "Failure rate (%)"
        f2_ = D.Filters(**{**filters.__dict__})
        attr = {"machine_id": "machines", "line_name": "lines", "product_type": "product_types"}[key_col]
        setattr(f2_, attr, [a_name, b_name])
        sql, params = D.explore_sql(tm, "Week", f2_, split=dim)
        df = q(sql, params)
        with card("card_cmp_trend"):
            card_title(f"{tm} per week", f"{a_name} vs {b_name}")
            if len(df):
                fig = px.line(df, x="dim", y="value", color="split", markers=True,
                              color_discrete_sequence=[T.INK, "#9A9A93"], labels={"dim": "Week", "value": tm,
                                                                                    "split": ""})
                fig.update_traces(line_width=2.5)
                fig.update_layout(height=340)
                chart(fig, key="cmp_trend")


def page_live():
    @st.fragment(run_every=30)
    def feed():
        t = datetime.now(timezone.utc)
        stats = q(f"SELECT COUNT(*) AS total, "
                  f"SUM(CASE WHEN cycle_ts >= @h1 THEN 1 ELSE 0 END) AS last_hour, "
                  f"SUM(CASE WHEN cycle_ts >= @h24 THEN 1 ELSE 0 END) AS last_day, "
                  f"SUM(CASE WHEN cycle_ts >= @h24 AND is_failure = 1 THEN 1 ELSE 0 END) AS fail_day, "
                  f"MAX(cycle_ts) AS latest FROM {D.VIEW} WHERE source = 'STREAM'",
                  {"h1": D._ts(t - timedelta(hours=1)), "h24": D._ts(t - timedelta(hours=24))})
        s = stats.iloc[0]
        latest = berlin(pd.Series([s["latest"]])).iloc[0] if pd.notna(s["latest"]) else None
        ago = (pd.Timestamp.now(tz=BERLIN) - latest).total_seconds() / 60 if latest is not None else None
        cols = st.columns(4, gap="small")
        vals = [("Streamed events (all time)", f"{int(s['total'] or 0):,}"),
                ("Last hour", f"{int(s['last_hour'] or 0)}"),
                ("Last 24 hours", f"{int(s['last_day'] or 0)} · {int(s['fail_day'] or 0)} failures"),
                ("Latest event", f"{ago:.0f} min ago" if ago is not None else "–")]
        for i, (lbl, v) in enumerate(vals):
            cols[i].markdown(T.kpi_tile(i, lbl, v, f"<span>{'auto-refresh 30 s' if i == 3 else 'Pub/Sub → Cloud Run → BigQuery'}</span>",
                                        latest.strftime("%d %b %H:%M:%S") if (i == 3 and latest is not None) else "live"),
                             unsafe_allow_html=True)
        st.write("")
        a, b = st.columns([1.25, 1], gap="small")
        with a, card("card_feed"):
            card_title("Newest events", "One row per machine cycle, newest first")
            feed_df = q(f"SELECT cycle_ts, machine_id, line_name, product_type, risk_level, is_failure, "
                        f"failure_mode_name, tool_wear_min, torque_nm, cycle_id FROM {D.VIEW} "
                        f"WHERE source = 'STREAM' ORDER BY cycle_ts DESC LIMIT 15", {})
            if len(feed_df):
                feed_df["cycle_ts"] = berlin(feed_df["cycle_ts"]).dt.strftime("%d %b %H:%M:%S")
                feed_df["is_failure"] = feed_df["is_failure"].map({1: "✕ failure", 0: ""})
                st.dataframe(feed_df.rename(columns={"cycle_ts": "time (Berlin)"}), width="stretch",
                             hide_index=True, height=420)
        with b, card("card_hourly"):
            card_title("Events per hour", "Last 24 hours · darkest = busiest hour")
            hourly = q(f"SELECT {D.HOUR_TS} AS hour, COUNT(*) AS n FROM {D.VIEW} WHERE source = 'STREAM' "
                       f"AND cycle_ts >= @h24 AND cycle_date >= @d24 GROUP BY hour ORDER BY hour",
                       {"h24": D._ts(t - timedelta(hours=24)), "d24": D.day_floor(t - timedelta(hours=24))})
            if len(hourly):
                chart(T.corbel_bars(berlin(hourly["hour"]).dt.strftime("%H:00"), hourly["n"], height=390),
                      key="hourly")
            else:
                st.caption("No streamed events in the last 24 hours – is the generator job paused?")
    feed()


{"Overview": page_overview, "Explore": page_explore, "Drill-down": page_drill,
 "Compare": page_compare, "Live": page_live}[page]()

st.markdown(f'<div class="cb-foot">Live data from BigQuery <code>ai4i_warehouse.v_cycle_enriched</code> · '
            f'cached {CACHE_TTL} s · rendered {datetime.now(timezone.utc).astimezone():%H:%M:%S} · '
            f'Group 9 · SRH Cloud Computing &amp; Data Architecture</div>', unsafe_allow_html=True)
