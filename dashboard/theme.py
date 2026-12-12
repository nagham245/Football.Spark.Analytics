"""Visual identity for the dashboard: colours, CSS, Plotly template and small HTML
components (KPI tiles, scoreboard, player cards, finding cards).

Only presentation lives here. Every number passed to these helpers comes from the
gold tables and reports written by the Spark pipeline.
"""
from __future__ import annotations

import html

import plotly.graph_objects as go
import plotly.io as pio
import streamlit as st

# ---------------------------------------------------------------- palette
NAVY_900 = "#0b1426"   # app background
NAVY_800 = "#0f1b33"   # chart surface / cards
NAVY_700 = "#13213d"
NAVY_600 = "#1c2d50"   # borders, grid
PITCH = "#1f7a4a"      # football pitch green
PITCH_DARK = "#103d27"
LIME = "#c4e538"       # accent: brand, highlights, goals
TEXT = "#eef2f8"
MUTED = "#9fb0c8"
FAINT = "#5d6f8c"

# League colours: fixed order, validated for colour-vision deficiency on the dark
# surface (adjacent pairs; league names are always shown as labels or legend too).
LEAGUE_ORDER = ["Premier League", "La Liga", "Serie A", "Ligue 1"]
LEAGUE_COLORS = {"Premier League": "#2b9be0", "La Liga": "#d9701f", "Serie A": "#22a876", "Ligue 1": "#a173ec"}
HOME, AWAY = "#3a8fe0", "#e2703a"
GOAL, NO_GOAL = LIME, "#6b7a90"
DRAW = "#6b7a90"
# Two-team comparison (team A / team B) re-uses the home/away pair.
CMP = [HOME, AWAY]
# Model colours (three MLlib models + benchmarks)
MODEL_COLORS = {"logistic_regression": "#2b9be0", "random_forest": "#d9701f", "gradient_boosted_trees": "#22a876",
                "statsbomb_xg_benchmark": "#a173ec", "baseline_constant_rate": "#6b7a90",
                "statsbomb_xg": "#a173ec"}
MODEL_NAMES = {"logistic_regression": "Logistic regression", "random_forest": "Random forest",
               "gradient_boosted_trees": "Gradient-boosted trees", "statsbomb_xg_benchmark": "StatsBomb xG (benchmark)",
               "statsbomb_xg": "StatsBomb xG (benchmark)", "baseline_constant_rate": "Constant base rate"}
MODEL_SHORT = {"logistic_regression": "LR", "random_forest": "RF", "gradient_boosted_trees": "GBT",
               "statsbomb_xg_benchmark": "SB", "baseline_constant_rate": "Base"}
# Player-role clusters (KMeans labels are data-driven; colours follow cluster id)
ROLE_COLORS = ["#2b9be0", "#d9701f", "#22a876", "#a173ec", "#e0b43a", "#d65a8a", "#7fb3d5", "#9aa5b1"]

FONT = ("Inter, 'Segoe UI', system-ui, -apple-system, Roboto, 'Helvetica Neue', Arial, sans-serif")


def pretty(label: str) -> str:
    """'high ball_recoveries, pass_completion_pct' -> 'high ball recoveries, pass completion %'."""
    return (label.replace("_p90", "").replace("_pct", " %").replace("npxg", "npxG").replace("_", " "))


def league_color_map(leagues) -> dict[str, str]:
    return {lg: LEAGUE_COLORS.get(lg, MUTED) for lg in leagues}


# ---------------------------------------------------------------- plotly template
def _template() -> go.layout.Template:
    t = go.layout.Template()
    t.layout = go.Layout(
        font=dict(family=FONT, color=TEXT, size=13),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        title=dict(font=dict(size=15, color=TEXT), x=0, xanchor="left", y=0.97),
        colorway=[LEAGUE_COLORS[lg] for lg in LEAGUE_ORDER],
        xaxis=dict(gridcolor="rgba(159,176,200,0.10)", zerolinecolor="rgba(159,176,200,0.25)",
                   linecolor=NAVY_600, tickfont=dict(color=MUTED, size=12), title=dict(font=dict(color=MUTED, size=12))),
        yaxis=dict(gridcolor="rgba(159,176,200,0.10)", zerolinecolor="rgba(159,176,200,0.25)",
                   linecolor=NAVY_600, tickfont=dict(color=MUTED, size=12), title=dict(font=dict(color=MUTED, size=12))),
        legend=dict(font=dict(color=MUTED, size=12), bgcolor="rgba(0,0,0,0)", orientation="h",
                    yanchor="bottom", y=1.0, xanchor="left", x=0, title=dict(text="")),
        hoverlabel=dict(bgcolor=NAVY_700, bordercolor=NAVY_600, font=dict(family=FONT, color=TEXT, size=13)),
        margin=dict(l=10, r=10, t=56, b=10),
        bargap=0.25,
    )
    return t


pio.templates["fsa"] = _template()
pio.templates.default = "plotly_dark+fsa"


def style(fig: go.Figure, height: int | None = None, title: str | None = None) -> go.Figure:
    """Apply the house style to a Plotly figure."""
    fig.update_layout(template="plotly_dark+fsa")
    if height:
        fig.update_layout(height=height)
    if title is not None:
        fig.update_layout(title=dict(text=title, y=0.985, yanchor="top"))
    # title on the first line, legend on its own line below it, so they never overlap
    has_title = bool(fig.layout.title.text)
    fig.update_layout(legend=dict(y=1.0, yanchor="bottom", traceorder="normal", title_text=""),
                      margin=dict(t=80 if has_title else 48))
    fig.update_traces(selector=dict(type="bar"), marker_line_width=0)
    return fig


# ---------------------------------------------------------------- CSS
_PITCH_SVG = (
    "data:image/svg+xml;utf8,"
    "<svg xmlns='http://www.w3.org/2000/svg' width='1200' height='240' viewBox='0 0 1200 240'>"
    "<g fill='none' stroke='rgba(255,255,255,0.08)' stroke-width='2'>"
    "<rect x='1' y='1' width='1198' height='238'/><line x1='600' y1='0' x2='600' y2='240'/>"
    "<circle cx='600' cy='120' r='70'/><circle cx='600' cy='120' r='3' fill='rgba(255,255,255,0.12)'/>"
    "<rect x='1' y='40' width='150' height='160'/><rect x='1' y='85' width='50' height='70'/>"
    "<rect x='1049' y='40' width='150' height='160'/><rect x='1149' y='85' width='50' height='70'/>"
    "<path d='M151 85 A45 45 0 0 1 151 155'/><path d='M1049 85 A45 45 0 0 0 1049 155'/></g></svg>"
)

CSS = f"""
<style>
:root {{ --fsa-lime:{LIME}; --fsa-navy:{NAVY_900}; --fsa-card:{NAVY_800}; --fsa-border:{NAVY_600};
        --fsa-text:{TEXT}; --fsa-muted:{MUTED}; --fsa-pitch:{PITCH}; }}
html, body, [class*="css"], .stApp {{ font-family: {FONT}; }}
.stApp {{
  background-color: {NAVY_900};
  background-image: repeating-linear-gradient(90deg, rgba(255,255,255,0.014) 0 90px, rgba(0,0,0,0) 90px 180px);
}}
.block-container {{ padding-top: 1.4rem; padding-bottom: 2rem; max-width: 1400px; }}
header[data-testid="stHeader"] {{ background: rgba(11,20,38,0.6); backdrop-filter: blur(6px); }}
h1, h2, h3 {{ color: {TEXT}; letter-spacing: -0.01em; }}
p, li, label {{ font-size: 0.98rem; }}

/* sidebar */
section[data-testid="stSidebar"] span[data-baseweb="tag"] {{ background:{LIME} !important; }}
section[data-testid="stSidebar"] span[data-baseweb="tag"] span {{ color:{NAVY_900} !important; font-weight:700; }}
section[data-testid="stSidebar"] span[data-baseweb="tag"] svg {{ fill:{NAVY_900}; color:{NAVY_900}; }}
section[data-testid="stSidebar"] {{ background: linear-gradient(180deg, #091226 0%, #0b1a2e 60%, {PITCH_DARK} 140%);
  border-right: 1px solid {NAVY_600}; }}
section[data-testid="stSidebar"] .stRadio > label {{ display:none; }}
section[data-testid="stSidebar"] div[role="radiogroup"] label {{
  padding: 0.5rem 0.75rem; border-radius: 10px; margin-bottom: 2px; width: 100%;
  border: 1px solid transparent; transition: background .15s ease; }}
section[data-testid="stSidebar"] div[role="radiogroup"] label:hover {{ background: rgba(196,229,56,0.07); }}
section[data-testid="stSidebar"] div[role="radiogroup"] label:has(input:checked) {{
  background: rgba(196,229,56,0.12); border-color: rgba(196,229,56,0.35); }}
section[data-testid="stSidebar"] div[role="radiogroup"] label p {{ font-size: 0.98rem; font-weight: 600; }}
.fsa-brand {{ display:flex; align-items:center; gap:.6rem; margin:.2rem 0 1rem 0; }}
.fsa-brand .ball {{ width:38px; height:38px; border-radius:50%; background: radial-gradient(circle at 35% 30%, #fff 0 18%, {LIME} 19% 100%);
  box-shadow: 0 0 0 3px rgba(196,229,56,0.18); }}
.fsa-brand .t1 {{ font-weight:800; font-size:1.05rem; color:{TEXT}; line-height:1.1; }}
.fsa-brand .t2 {{ font-size:.75rem; color:{MUTED}; letter-spacing:.12em; text-transform:uppercase; }}
.fsa-side-note {{ font-size:.8rem; color:{MUTED}; border-top:1px solid {NAVY_600}; padding-top:.7rem; margin-top:.6rem; }}

/* hero / page header */
.fsa-hero {{ position:relative; border-radius:16px; padding:.95rem 1.4rem .9rem 1.4rem; margin-bottom:.9rem;
  background-color:{PITCH_DARK};
  background-image: url("{_PITCH_SVG}"), linear-gradient(115deg, #0e4a2e 0%, #0f2a3f 55%, {NAVY_800} 100%);
  background-size: cover, cover; background-position: center; border:1px solid rgba(196,229,56,0.18); }}
.fsa-hero .kicker {{ color:{LIME}; font-weight:700; font-size:.78rem; letter-spacing:.16em; text-transform:uppercase; }}
.fsa-hero h1 {{ margin:.1rem 0 .2rem 0; font-size:1.65rem; font-weight:800; padding:0; color:{TEXT}; }}
.fsa-hero .lede {{ color:#d5deea; max-width: 70rem; font-size:1.0rem; margin:0; }}
.fsa-chips {{ margin-top:.5rem; display:flex; flex-wrap:wrap; gap:.4rem; }}
.fsa-chip {{ display:inline-flex; align-items:center; gap:.35rem; font-size:.8rem; color:{TEXT};
  border:1px solid rgba(255,255,255,0.16); background:rgba(11,20,38,0.45); padding:.18rem .6rem; border-radius:999px; }}
.fsa-dot {{ width:9px; height:9px; border-radius:50%; display:inline-block; }}

/* section header */
.fsa-section {{ display:flex; align-items:baseline; gap:.7rem; margin:1.2rem 0 .45rem 0; }}
.fsa-section .bar {{ width:4px; height:1.2rem; background:{LIME}; border-radius:2px; align-self:center; }}
.fsa-section .h {{ font-size:1.22rem; font-weight:750; color:{TEXT}; }}
.fsa-section .s {{ color:{FAINT}; font-size:.82rem; }}
.fsa-banner {{ display:flex; align-items:center; gap:.6rem; font-size:1.05rem; font-weight:800; margin:.2rem 0 .5rem 0; }}

/* KPI tiles */
.fsa-kpis {{ display:grid; grid-template-columns: repeat(auto-fit, minmax(128px, 1fr)); gap:.6rem; margin:.3rem 0 .6rem 0; }}
.fsa-kpi {{ background:{NAVY_800}; border:1px solid {NAVY_600}; border-top:3px solid {LIME}; border-radius:12px;
  padding:.75rem .9rem .7rem .9rem; }}
.fsa-kpi .l {{ color:{MUTED}; font-size:.72rem; font-weight:700; letter-spacing:.1em; text-transform:uppercase; display:flex; align-items:center; gap:.35rem; white-space:nowrap; overflow:hidden; }}
.fsa-kpi .ic {{ font-size:.95rem; }}
.fsa-kpi .v {{ color:{TEXT}; font-size:1.85rem; font-weight:850; font-variant-numeric: tabular-nums; line-height:1.1; margin-top:.25rem; display:flex; align-items:center; gap:.45rem; white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }}
.fsa-kpi .v.small {{ font-size:1.15rem; }}
.fsa-kpi .v.mid {{ font-size:1.45rem; }}
.fsa-kpi .d {{ color:{FAINT}; font-size:.74rem; margin-top:.15rem; white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }}
.fsa-kpi {{ cursor:default; }}

/* league cards */
.fsa-cards {{ display:grid; grid-template-columns: repeat(auto-fit, minmax(205px, 1fr)); gap:.8rem; }}
.fsa-card {{ color:{TEXT}; background:{NAVY_800}; border:1px solid {NAVY_600}; border-radius:14px; padding:.9rem 1rem; }}
.fsa-card .top {{ display:flex; align-items:center; justify-content:space-between; }}
.fsa-card .name {{ font-weight:800; font-size:1.05rem; white-space:nowrap; }}
.fsa-card .tag {{ font-size:.72rem; color:{MUTED}; letter-spacing:.1em; text-transform:uppercase; }}
.fsa-card .champ {{ margin:.55rem 0 .5rem 0; font-size:.92rem; color:#d5deea; }}
.fsa-card .crow {{ display:flex; align-items:center; gap:.6rem; margin:.65rem 0 .2rem 0; }}
.fsa-card .crow .cn {{ font-weight:800; font-size:1rem; line-height:1.15; }}
.fsa-card .crow .cs {{ color:{MUTED}; font-size:.76rem; }}
.fsa-card .srow {{ color:#d5deea; font-size:.84rem; margin:.25rem 0 .6rem 0; white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }}
.fsa-flagname {{ display:inline-flex; align-items:center; gap:.45rem; }}
.fsa-card .champ b {{ color:{TEXT}; }}
.fsa-card .grid {{ display:grid; grid-template-columns: repeat(3, 1fr); gap:.4rem; }}
.fsa-card .grid .v {{ font-size:1.15rem; font-weight:750; font-variant-numeric: tabular-nums; }}
.fsa-card .grid .l {{ font-size:.7rem; color:{MUTED}; text-transform:uppercase; letter-spacing:.08em; }}

/* scoreboard */
.fsa-score {{ color:{TEXT}; display:grid; grid-template-columns: 1fr auto 1fr; align-items:center; gap:1rem;
  background: linear-gradient(90deg, rgba(58,143,224,0.18), {NAVY_800} 35%, {NAVY_800} 65%, rgba(226,112,58,0.18));
  border:1px solid {NAVY_600}; border-radius:16px; padding:1rem 1.4rem; margin:.4rem 0 .8rem 0; }}
.fsa-score .team {{ font-size:1.35rem; font-weight:800; display:flex; align-items:center; gap:.7rem; }}
.fsa-score .team.away {{ justify-content:flex-end; }}
.fsa-score .team.away {{ text-align:right; }}
.fsa-score .venue {{ color:{MUTED}; font-size:.75rem; letter-spacing:.14em; text-transform:uppercase; }}
.fsa-score .board {{ text-align:center; }}
.fsa-score .nums {{ font-size:2.6rem; font-weight:900; font-variant-numeric: tabular-nums; letter-spacing:.05em;
  background:#060c18; border:1px solid {NAVY_600}; border-radius:10px; padding:.05rem 1rem; color:{TEXT}; }}
.fsa-score .meta {{ color:{MUTED}; font-size:.8rem; margin-top:.3rem; }}
.fsa-score .xg {{ color:{LIME}; font-weight:700; font-size:.9rem; margin-top:.15rem; }}

/* stat comparison rows (match centre, team comparison) */
.fsa-cmp {{ color:{TEXT}; background:{NAVY_800}; border:1px solid {NAVY_600}; border-radius:14px; padding:.6rem 1rem; }}
.fsa-cmp .hdr {{ display:flex; justify-content:space-between; font-weight:800; padding:.2rem 0 .4rem 0; gap:1rem; }}
.fsa-cmp .hdr span {{ display:inline-flex; align-items:center; gap:.45rem; }}
.fsa-cmp .row {{ display:grid; grid-template-columns: 52px minmax(40px,1fr) 128px minmax(40px,1fr) 52px; align-items:center; gap:.5rem; padding:.32rem 0; }}
.fsa-cmp .lab {{ text-align:center; color:{MUTED}; font-size:.82rem; }}
.fsa-cmp .num {{ font-weight:750; font-variant-numeric: tabular-nums; }}
.fsa-cmp .num.r {{ text-align:right; }}
.fsa-cmp .track {{ height:8px; background:rgba(159,176,200,0.12); border-radius:4px; position:relative; overflow:hidden; }}
.fsa-cmp .fill {{ position:absolute; top:0; bottom:0; border-radius:4px; }}

/* player cards */
.fsa-pcards {{ display:grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap:.8rem; }}
.fsa-pcard {{ color:{TEXT}; position:relative; background: linear-gradient(160deg, #123a2a 0%, {NAVY_800} 55%); border:1px solid {NAVY_600};
  border-radius:16px; padding:.9rem 1rem .85rem 1rem; overflow:hidden; }}
.fsa-pcard .rank {{ position:absolute; right:.8rem; top:.4rem; font-size:2.4rem; font-weight:900; color:rgba(196,229,56,0.18); }}
.fsa-pcard .nm {{ font-size:1.08rem; font-weight:800; padding-right:2.4rem; }}
.fsa-pcard .tm {{ color:{MUTED}; font-size:.82rem; margin-bottom:.55rem; display:flex; align-items:center; gap:.4rem; }}
.fsa-pcard .big {{ font-size:2rem; font-weight:900; color:{LIME}; font-variant-numeric: tabular-nums; line-height:1; }}
.fsa-pcard .bigl {{ font-size:.72rem; color:{MUTED}; text-transform:uppercase; letter-spacing:.1em; margin-bottom:.5rem; }}
.fsa-pcard .mini {{ display:grid; grid-template-columns: repeat(3, 1fr); gap:.3rem; border-top:1px solid {NAVY_600}; padding-top:.5rem; }}
.fsa-pcard .mini .v {{ font-weight:750; font-variant-numeric: tabular-nums; }}
.fsa-pcard .mini .l {{ font-size:.68rem; color:{MUTED}; text-transform:uppercase; letter-spacing:.06em; }}
.fsa-role {{ display:inline-block; font-size:.72rem; font-weight:700; padding:.12rem .5rem; border-radius:999px;
  background:rgba(196,229,56,0.12); color:{LIME}; border:1px solid rgba(196,229,56,0.3); margin-bottom:.45rem; }}

/* percentile bars (scouting profile) */
.fsa-prof {{ color:{TEXT}; background:{NAVY_800}; border:1px solid {NAVY_600}; border-radius:14px; padding:.8rem 1rem; }}
.fsa-prof .hd {{ font-weight:800; font-size:1.05rem; }}
.fsa-prof .sub {{ color:{MUTED}; font-size:.82rem; margin-bottom:.5rem; }}
.fsa-prof .grp {{ color:{LIME}; font-size:.72rem; font-weight:700; letter-spacing:.12em; text-transform:uppercase; margin:.5rem 0 .2rem 0; }}
.fsa-prof .row {{ display:grid; grid-template-columns: 150px 1fr 60px 40px; align-items:center; gap:.5rem; padding:.18rem 0; }}
.fsa-prof .lab {{ color:#d5deea; font-size:.85rem; }}
.fsa-prof .val {{ text-align:right; font-variant-numeric: tabular-nums; font-size:.85rem; }}
.fsa-prof .pct {{ text-align:right; color:{MUTED}; font-size:.78rem; font-variant-numeric: tabular-nums; }}
.fsa-prof .track {{ height:8px; background:rgba(159,176,200,0.12); border-radius:4px; overflow:hidden; }}
.fsa-prof .fill {{ height:100%; border-radius:4px; }}

/* findings */
.fsa-find {{ color:{TEXT}; background:{NAVY_800}; border:1px solid {NAVY_600}; border-left:4px solid {LIME}; border-radius:12px;
  padding:.8rem 1rem; margin-bottom:.6rem; }}
.fsa-find .k {{ color:{LIME}; font-size:.72rem; font-weight:700; letter-spacing:.12em; text-transform:uppercase; }}
.fsa-find .t {{ font-weight:750; font-size:1.02rem; margin:.15rem 0 .25rem 0; }}
.fsa-find .b {{ color:#d5deea; font-size:.9rem; }}
.fsa-find.compact {{ padding:.6rem .9rem; }}
.fsa-find.compact .t {{ margin:.1rem 0 0 0; font-size:.98rem; }}
.fsa-find .src {{ color:{FAINT}; font-size:.76rem; margin-top:.35rem; }}

/* status chips (data quality) */
.fsa-ok, .fsa-bad, .fsa-info {{ display:inline-block; font-size:.75rem; font-weight:700; padding:.1rem .5rem; border-radius:999px; }}
.fsa-ok {{ background:rgba(34,168,118,0.16); color:#6fe0b0; border:1px solid rgba(34,168,118,0.45); }}
.fsa-bad {{ background:rgba(226,80,80,0.16); color:#ff9a9a; border:1px solid rgba(226,80,80,0.45); }}
.fsa-info {{ background:rgba(159,176,200,0.12); color:{MUTED}; border:1px solid rgba(159,176,200,0.3); }}

.fsa-note {{ color:{MUTED}; font-size:.85rem; }}
.fsa-footer {{ color:{FAINT}; font-size:.8rem; border-top:1px solid {NAVY_600}; margin-top:2rem; padding-top:.8rem; }}
.fsa-footer a {{ color:{MUTED}; }}
div[data-testid="stPlotlyChart"] {{ background:{NAVY_800}; border:1px solid {NAVY_600}; border-radius:14px; padding:.35rem .5rem; }}
div[data-testid="stDataFrame"] {{ border:1px solid {NAVY_600}; border-radius:12px; }}
div[data-testid="stExpander"] details {{ background:{NAVY_800}; border:1px solid {NAVY_600}; border-radius:12px; }}
div[data-testid="stMetric"] {{ background:{NAVY_800}; border:1px solid {NAVY_600}; border-radius:12px; padding:.6rem .8rem; }}
</style>
"""


def inject_css() -> None:
    st.markdown(CSS, unsafe_allow_html=True)


# ---------------------------------------------------------------- components
def esc(x) -> str:
    return html.escape(str(x))


def hero(kicker: str, title: str, lede: str, chips: list[tuple[str, str | None]] | None = None) -> None:
    """chips: (label, colour or None, optional icon html) tuples."""
    chips_html = ""
    if chips:
        items = []
        for chip in chips:
            label, color = chip[0], chip[1]
            icon = chip[2] if len(chip) > 2 else ""
            dot = f'<span class="fsa-dot" style="background:{color}"></span>' if color and not icon else ""
            items.append(f'<span class="fsa-chip">{icon}{dot}{esc(label)}</span>')
        chips_html = f'<div class="fsa-chips">{"".join(items)}</div>'
    st.markdown(f'<div class="fsa-hero"><div class="kicker">{esc(kicker)}</div><h1>{esc(title)}</h1>'
                f'<p class="lede">{lede}</p>{chips_html}</div>', unsafe_allow_html=True)


def section(title: str, subtitle: str = "") -> None:
    st.markdown(f'<div class="fsa-section"><span class="bar"></span><span class="h">{esc(title)}</span>'
                f'<span class="s">{esc(subtitle)}</span></div>', unsafe_allow_html=True)


def kpis(items: list[tuple]) -> None:
    """items: (label, value, detail[, icon[, value_html]]). The detail is a short sub-line and also
    the hover tooltip; value_html (e.g. a crest + name) replaces the plain value when given."""
    cells = []
    for it in items:
        label, value, detail = it[0], it[1], it[2]
        icon = it[3] if len(it) > 3 else ""
        vhtml = it[4] if len(it) > 4 else None
        n = len(str(value))
        small = " small" if vhtml or n > 10 else (" mid" if n > 6 else "")
        ic = f'<span class="ic">{icon}</span>' if icon else ""
        cells.append(f'<div class="fsa-kpi" title="{esc(label)}: {esc(detail)}"><div class="l">{ic}{esc(label)}</div>'
                     f'<div class="v{small}">{vhtml or esc(value)}</div><div class="d">{esc(detail)}</div></div>')
    st.markdown(f'<div class="fsa-kpis">{"".join(cells)}</div>', unsafe_allow_html=True)


def banner(html_inner: str) -> None:
    st.markdown(f'<div class="fsa-banner">{html_inner}</div>', unsafe_allow_html=True)


def league_cards(cards: list[dict]) -> None:
    """card: name, color, tag, flag (html), crest (html), champion, champ_sub, scorer, stats [(label, value)]."""
    out = []
    for c in cards:
        stats = "".join(f'<div><div class="v">{esc(v)}</div><div class="l">{esc(l)}</div></div>' for l, v in c["stats"])
        out.append(f'<div class="fsa-card" style="border-top:3px solid {c["color"]}"><div class="top">'
                   f'<span class="name fsa-flagname">{c.get("flag", "")}{esc(c["name"])}</span>'
                   f'<span class="tag">{esc(c["tag"])}</span></div>'
                   f'<div class="crow">{c.get("crest", "")}<div><div class="cn">{esc(c["champion"])}</div>'
                   f'<div class="cs">🏆 {esc(c["champ_sub"])}</div></div></div>'
                   f'<div class="srow" title="Top scorer">👟 {c["scorer"]}</div><div class="grid">{stats}</div></div>')
    st.markdown(f'<div class="fsa-cards">{"".join(out)}</div>', unsafe_allow_html=True)


def scoreboard(home: str, away: str, hg: int, ag: int, meta: str, xg_line: str,
               home_crest: str = "", away_crest: str = "") -> None:
    st.markdown(f'<div class="fsa-score"><div><div class="venue">Home</div><div class="team">{home_crest}{esc(home)}</div></div>'
                f'<div class="board"><span class="nums">{hg} – {ag}</span><div class="xg">{esc(xg_line)}</div>'
                f'<div class="meta">{esc(meta)}</div></div>'
                f'<div><div class="venue" style="text-align:right">Away</div><div class="team away">{esc(away)}{away_crest}</div></div></div>',
                unsafe_allow_html=True)


def compare_rows(rows: list[tuple[str, float, float, str]], left_color: str = HOME, right_color: str = AWAY,
                 header: tuple[str, str] | None = None, header_icons: tuple[str, str] = ("", "")) -> None:
    """Mirrored bars: (label, left value, right value, number format)."""
    out = []
    if header:
        out.append(f'<div class="hdr"><span style="color:{left_color}">{header_icons[0]}{esc(header[0])}</span>'
                   f'<span style="color:{right_color};text-align:right">{esc(header[1])}{header_icons[1]}</span></div>')
    for label, a, b, fmt in rows:
        tot = (abs(a) + abs(b)) or 1
        pa, pb = 100 * abs(a) / tot, 100 * abs(b) / tot
        out.append(
            f'<div class="row"><span class="num">{fmt.format(a)}</span>'
            f'<div class="track"><div class="fill" style="right:0;width:{pa:.1f}%;background:{left_color}"></div></div>'
            f'<span class="lab">{esc(label)}</span>'
            f'<div class="track"><div class="fill" style="left:0;width:{pb:.1f}%;background:{right_color}"></div></div>'
            f'<span class="num r">{fmt.format(b)}</span></div>')
    st.markdown(f'<div class="fsa-cmp">{"".join(out)}</div>', unsafe_allow_html=True)


def player_cards(cards: list[dict]) -> None:
    out = []
    for i, c in enumerate(cards, 1):
        role = f'<span class="fsa-role">{esc(c["role"])}</span>' if c.get("role") else ""
        mini = "".join(f'<div><div class="v">{esc(v)}</div><div class="l">{esc(l)}</div></div>' for l, v in c["mini"])
        out.append(f'<div class="fsa-pcard"><div class="rank">{i}</div>{role}<div class="nm">{esc(c["name"])}</div>'
                   f'<div class="tm">{c.get("crest", "")}{esc(c["team"])} · {esc(c["sub"])}</div>'
                   f'<div class="big">{esc(c["big"])}</div><div class="bigl">{esc(c["big_label"])}</div>'
                   f'<div class="mini">{mini}</div></div>')
    st.markdown(f'<div class="fsa-pcards">{"".join(out)}</div>', unsafe_allow_html=True)


def profile(name: str, sub: str, groups: list[tuple[str, list[tuple[str, str, float]]]], color: str = LIME,
            crest: str = "") -> None:
    """Scouting profile: groups of (label, formatted value, percentile 0-100)."""
    body = []
    for g, rows in groups:
        body.append(f'<div class="grp">{esc(g)}</div>')
        for label, val, pct in rows:
            body.append(f'<div class="row"><span class="lab">{esc(label)}</span><div class="track">'
                        f'<div class="fill" style="width:{max(pct, 1):.0f}%;background:{color}"></div></div>'
                        f'<span class="val">{esc(val)}</span><span class="pct">{pct:.0f}</span></div>')
    st.markdown(f'<div class="fsa-prof"><div class="hd" style="display:flex;align-items:center;gap:.5rem">{crest}'
                f'{esc(name)}</div><div class="sub">{esc(sub)}</div>'
                f'{"".join(body)}</div>', unsafe_allow_html=True)


def finding(kicker: str, title: str, body: str = "", source: str = "", compact: bool = False) -> None:
    src = f'<div class="src">Source: {esc(source)}</div>' if source and not compact else ""
    b = f'<div class="b">{body}</div>' if body and not compact else ""
    tip = f' title="{esc(body)}"' if compact and body else ""
    cls = "fsa-find compact" if compact else "fsa-find"
    st.markdown(f'<div class="{cls}"{tip}><div class="k">{esc(kicker)}</div><div class="t">{esc(title)}</div>'
                f'{b}{src}</div>', unsafe_allow_html=True)


def status_chip(ok: bool | None, text: str) -> str:
    cls = "fsa-info" if ok is None else ("fsa-ok" if ok else "fsa-bad")
    return f'<span class="{cls}">{esc(text)}</span>'


def footer(attribution_md: str) -> None:
    st.markdown(f'<div class="fsa-footer">{attribution_md}</div>', unsafe_allow_html=True)
