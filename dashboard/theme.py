"""Corbel-style monochrome design system (inspired by 21st.dev 'Corbel - Sales Analytics Dashboard').

Look: warm light-grey canvas, large rounded cards (white / light grey / mid grey / black),
black pill for the active tab, green/red delta badges, hatched grey bars with the key bar
in solid black, dashed grid lines, greyscale heatmaps and donuts.
"""
import html

import plotly.graph_objects as go
import plotly.io as pio

# ---------------------------------------------------------------- tokens
INK = "#141414"        # near-black: text, dark cards, highlight bars
CANVAS = "#EDEDEA"     # page background
PAPER = "#FAFAF8"      # white cards
STONE = "#E2E2DD"      # light grey card
SLATE = "#CFCFC8"      # mid grey card
MUTED = "#6B6B66"      # secondary text
GRID = "#D6D6D0"       # dashed grid lines
GREEN, GREEN_BG = "#2E7D4F", "#DCEFE2"
RED, RED_BG = "#B3412F", "#F6DFDA"
GREYS = [INK, "#55554F", "#8A8A83", "#B5B5AE", "#D9D9D3"]
RISK_COLORS = {"LOW": "#B5B5AE", "MEDIUM": "#6B6B66", "HIGH": INK}

CSS = f"""
<style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&display=swap');
html, body, [class*="css"], .stApp, .stMarkdown, button, input, textarea, select {{
  font-family: 'Inter', system-ui, sans-serif !important; }}
.stApp {{ background: {CANVAS}; }}
header[data-testid="stHeader"] {{ background: transparent; }}
.block-container {{ padding-top: 1.4rem; padding-bottom: 3rem; max-width: 1360px; }}
h1, h2, h3 {{ letter-spacing: -0.02em; color: {INK}; }}

/* ---------- brand row ---------- */
.cb-brand {{ display:flex; align-items:center; gap:12px; }}
.cb-logo {{ width:42px; height:42px; border-radius:12px; background:{INK}; color:#fff;
  display:flex; align-items:center; justify-content:center; font-weight:800; font-size:20px; }}
.cb-brand b {{ font-size:17px; color:{INK}; display:block; line-height:1.1; }}
.cb-brand span {{ font-size:12.5px; color:{MUTED}; }}
.cb-title {{ font-size:38px; font-weight:700; letter-spacing:-0.03em; color:{INK}; margin:6px 0 2px; }}
.cb-sub {{ color:{MUTED}; font-size:14px; margin-bottom:6px; }}
.cb-live {{ display:inline-flex; align-items:center; gap:8px; background:{PAPER}; border-radius:999px;
  padding:7px 14px; font-size:14px; color:{INK}; float:right; box-shadow:0 1px 0 rgba(0,0,0,.04); }}
.cb-dot {{ width:9px; height:9px; border-radius:50%; background:{INK}; box-shadow:0 0 0 3px #d4d4ce; }}
.cb-dot.on {{ animation: pulse 1.6s infinite; }}
@keyframes pulse {{ 0%{{box-shadow:0 0 0 0 rgba(20,20,20,.45)}} 100%{{box-shadow:0 0 0 9px rgba(20,20,20,0)}} }}
.cb-period {{ color:{MUTED}; font-size:14px; padding-top:9px; text-align:center; }}

/* ---------- pill navigation (segmented controls) ---------- */
div[data-testid="stButtonGroup"] {{ background:{PAPER}; border-radius:999px; padding:4px; width:fit-content; }}
div[data-testid="stButtonGroup"] button {{ border:none !important; border-radius:999px !important;
  background:transparent !important; color:{INK} !important; font-weight:500; padding:6px 16px !important; }}
div[data-testid="stButtonGroup"] button[kind$="Active"], div[data-testid="stButtonGroup"] button[aria-checked="true"] {{
  background:{INK} !important; color:#fff !important; }}
div[data-testid="stButtonGroup"] button p {{ color:inherit !important; }}

/* ---------- cards: st.container(key="card_*" / "dark_*" / "stone_*") ---------- */
[class*="st-key-card"], [class*="st-key-dark"], [class*="st-key-stone"] {{
  border-radius:24px; padding:20px 22px 16px; }}
[class*="st-key-card"] {{ background:{PAPER}; }}
[class*="st-key-stone"] {{ background:{STONE}; }}
[class*="st-key-dark"] {{ background:{INK}; }}
[class*="st-key-dark"] *, [class*="st-key-dark"] p {{ color:#F2F2EE !important; }}
.cb-card-title {{ font-size:15px; font-weight:600; color:{INK}; margin-bottom:2px; }}
.cb-card-sub {{ font-size:13px; color:{MUTED}; }}

/* ---------- KPI tiles ---------- */
.kpi {{ border-radius:24px; padding:18px 20px 14px; min-height:158px; position:relative; }}
.kpi.k0 {{ background:{INK}; color:#fff; }} .kpi.k1 {{ background:{PAPER}; }}
.kpi.k2 {{ background:{STONE}; }} .kpi.k3 {{ background:{SLATE}; }}
.kpi .lbl {{ font-size:13.5px; font-weight:500; opacity:.85; }}
.kpi .val {{ font-size:30px; font-weight:700; letter-spacing:-0.02em; margin:6px 0 6px; }}
.kpi .row {{ display:flex; align-items:center; gap:8px; font-size:13px; }}
.kpi .foot {{ border-top:1px dashed rgba(127,127,120,.45); margin-top:12px; padding-top:9px;
  font-size:13px; text-decoration:underline; text-underline-offset:3px; }}
.kpi svg {{ position:absolute; right:18px; top:46px; }}
.badge {{ border-radius:7px; padding:2px 7px; font-weight:600; font-size:12px; }}
.badge.up {{ background:{GREEN_BG}; color:{GREEN}; }} .badge.down {{ background:{RED_BG}; color:{RED}; }}
.badge.flat {{ background:#E6E6E1; color:{MUTED}; }}
.k0 .badge.up {{ background:#24452f; color:#9fe0b4; }} .k0 .badge.down {{ background:#4a2520; color:#f3a99b; }}
.k0 .badge.flat {{ background:#2a2a28; color:#cfcfc8; }}

/* ---------- breadcrumb ---------- */
.crumb {{ font-size:14px; color:{MUTED}; }} .crumb b {{ color:{INK}; }}

/* ---------- tables, inputs ---------- */
[data-testid="stDataFrame"] {{ border-radius:14px; overflow:hidden; }}
div[data-baseweb="select"] > div, .stDateInput input {{ border-radius:12px !important; background:{PAPER}; }}
.stButton button, .stDownloadButton button, [data-testid="stPopover"] button {{
  border-radius:999px !important; font-weight:600; }}
.stDownloadButton button {{ background:{INK} !important; color:#fff !important; border:none; }}
.stDownloadButton button p {{ color:#fff !important; }}
.cb-foot {{ color:{MUTED}; font-size:12.5px; text-align:center; margin-top:28px; }}
</style>
"""

# --------------------------------------------------------- plotly template
pio.templates["corbel"] = go.layout.Template(layout=go.Layout(
    font=dict(family="Inter, system-ui, sans-serif", color=INK, size=13),
    paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
    colorway=GREYS + [GREEN, RED],
    xaxis=dict(showgrid=False, zeroline=False, linecolor="rgba(0,0,0,0)", tickfont=dict(color=MUTED), automargin=True),
    yaxis=dict(gridcolor=GRID, griddash="dash", zeroline=False, tickfont=dict(color=MUTED), automargin=True),
    hoverlabel=dict(bgcolor=INK, font=dict(color="#fff", family="Inter"), bordercolor=INK),
    legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0, font=dict(color=MUTED)),
    margin=dict(l=10, r=10, t=30, b=10),
))
pio.templates.default = "corbel"


def corbel_bars(x, y, highlight=None, avg=True, fmt=",.0f", height=340, name="value"):
    """Hatched grey pill bars, one solid black highlighted bar (default: the maximum), dashed average."""
    y = list(y)
    hi = highlight if highlight is not None else (max(range(len(y)), key=lambda i: y[i] or 0) if y else None)
    fig = go.Figure(go.Bar(
        x=list(x), y=y, name=name,
        marker=dict(color=[INK if i == hi else "#ECECE7" for i in range(len(y))],
                    pattern=dict(shape=["" if i == hi else "/" for i in range(len(y))],
                                 fgcolor="#BDBDB6", size=7, solidity=0.25),
                    line=dict(color=["rgba(0,0,0,0)" if i == hi else "#C9C9C2" for i in range(len(y))], width=1),
                    cornerradius=14),
        hovertemplate=f"%{{x}}<br><b>%{{y:{fmt}}}</b><extra></extra>"))
    if avg and y:
        mean = sum(v or 0 for v in y) / len(y)
        fig.add_hline(y=mean, line=dict(color=MUTED, dash="dash", width=1),
                      annotation=dict(text=f"avg {mean:{fmt}}", bgcolor=STONE, font=dict(size=11, color=INK),
                                      borderpad=4), annotation_position="top right")
    fig.update_layout(height=height, bargap=0.45, showlegend=False)
    return fig


def gauge(value, title, suffix="%", dark=True, height=260):
    """Semi-circle gauge like Corbel's 'Sales performance' card."""
    fg = "#F2F2EE" if dark else INK
    fig = go.Figure(go.Indicator(
        mode="gauge+number", value=value,
        number=dict(suffix=suffix, font=dict(size=46, color=fg), valueformat=".1f"),
        gauge=dict(axis=dict(range=[0, 100], tickcolor="#55554f", tickfont=dict(color="#8a8a83", size=10),
                             tickwidth=1, nticks=11),
                   bar=dict(color=fg, thickness=0.28),
                   bgcolor="#2a2a28" if dark else STONE, borderwidth=0,
                   steps=[dict(range=[0, 100], color="#2a2a28" if dark else STONE)]),
        title=dict(text=title, font=dict(size=14, color=fg))))
    fig.update_layout(height=height, margin=dict(l=24, r=24, t=50, b=0))
    return fig


def sparkline_svg(values, color, kind="line", w=96, h=46):
    """Tiny inline SVG for KPI tiles (line, or Corbel's mini bars)."""
    vals = [float(v) for v in values if v is not None][-14:]
    if len(vals) < 2:
        return ""
    lo, hi = min(vals), max(vals)
    rng = (hi - lo) or 1
    if kind == "bars":
        n = len(vals); bw = w / (n * 1.6)
        rects = "".join(
            f'<rect x="{i * w / n:.1f}" y="{h - 6 - (v - lo) / rng * (h - 10):.1f}" width="{bw:.1f}" '
            f'height="{6 + (v - lo) / rng * (h - 10):.1f}" rx="{bw / 2:.1f}" fill="{color}" '
            f'opacity="{0.35 + 0.65 * (i + 1) / n:.2f}"/>' for i, v in enumerate(vals))
        return f'<svg width="{w}" height="{h}">{rects}</svg>'
    pts = " ".join(f"{i * w / (len(vals) - 1):.1f},{h - 4 - (v - lo) / rng * (h - 8):.1f}"
                   for i, v in enumerate(vals))
    last = pts.split()[-1].split(",")
    return (f'<svg width="{w}" height="{h}"><polyline points="{pts}" fill="none" stroke="{color}" '
            f'stroke-width="2" stroke-linejoin="round"/><circle cx="{last[0]}" cy="{last[1]}" r="3.5" '
            f'fill="{color}"/></svg>')


def kpi_tile(i, label, value, delta_html, foot, spark=""):
    return (f'<div class="kpi k{i}"><div class="lbl">{html.escape(label)}</div>'
            f'<div class="val">{value}</div><div class="row">{delta_html}</div>{spark}'
            f'<div class="foot">{html.escape(foot)}</div></div>')


def delta_badge(cur, prev, good_when_up=True, pct_points=False):
    """Green/red badge vs the previous period; for rates the change is shown in percentage points."""
    if prev is None or cur is None:
        return '<span class="badge flat">all time</span>'
    if pct_points:
        diff = cur - prev
        text = f"{'↑' if diff >= 0 else '↓'} {abs(diff):.2f} pt"
    else:
        if not prev:
            return '<span class="badge flat">new</span><span>vs previous period</span>'
        diff = (cur - prev) / prev * 100
        text = f"{'↑' if diff >= 0 else '↓'} {abs(diff):.1f}%"
    if abs(diff) < 1e-9:
        cls = "flat"
    else:
        cls = "up" if (diff > 0) == good_when_up else "down"
    return f'<span class="badge {cls}">{text}</span><span>vs previous period</span>'
