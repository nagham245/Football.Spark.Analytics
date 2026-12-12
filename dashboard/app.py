"""Football Spark Analytics dashboard (Streamlit).

Every number shown here is read from the gold tables and reports written by the
PySpark pipeline (src/bronze.py -> src/clean.py -> src/analytics.py -> src/xg_model.py
-> src/player_roles.py). The dashboard never touches raw data and never calls an
external service; it only reads Parquet and JSON files from data/processed/gold and reports/.

Run:  streamlit run dashboard/app.py
"""
from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots

sys.path.insert(0, str(Path(__file__).resolve().parent))
import clubs  # noqa: E402
import gold_data as data  # noqa: E402
import theme as th  # noqa: E402
from pitch import pitch  # noqa: E402

ATTRIBUTION = ('Data: <a href="https://github.com/statsbomb/open-data">StatsBomb Open Data</a> '
               "(Data provided by StatsBomb), season 2015/16, historical. Processed with Apache Spark (PySpark) "
               "and Spark MLlib. Code builds on the MIT-licensed soccer-spark-analysis project.")

PAGES = ["Overview", "Leagues & Teams", "Scouting Center", "Match Center", "xG Analytics", "Data Quality",
         "Findings"]
PAGE_ICONS = {"Overview": "🏟️", "Leagues & Teams": "🏆", "Scouting Center": "🔎", "Match Center": "⚽",
              "xG Analytics": "🎯", "Data Quality": "🧪", "Findings": "💡"}

SHORT = {"Premier League": "PL", "La Liga": "LL", "Serie A": "SA", "Ligue 1": "L1"}
LABELS = {
    "goals": "Goals", "npxg": "Non-penalty xG", "npg_minus_npxg": "NP goals − npxG", "assists": "Assists",
    "key_passes": "Key passes", "goals_p90": "Goals per 90", "npxg_p90": "npxG per 90", "shots_p90": "Shots per 90",
    "key_passes_p90": "Key passes per 90", "assists_p90": "Assists per 90",
    "progressive_passes_p90": "Progressive passes per 90", "pressures_p90": "Pressures per 90",
    "interceptions_p90": "Interceptions per 90", "ball_recoveries_p90": "Ball recoveries per 90",
    "dribbles_p90": "Dribbles per 90", "pass_completion_pct": "Pass completion %", "clearances_p90": "Clearances per 90",
    "carries_p90": "Carries per 90", "minutes": "Minutes", "shots": "Shots", "xg": "xG",
}

st.set_page_config(page_title="Football Spark Analytics", page_icon="⚽", layout="wide",
                   initial_sidebar_state="expanded")
th.inject_css()


# ---------------------------------------------------------------- cached loaders
@st.cache_data(show_spinner="Loading Spark gold table…")
def load(name: str) -> pd.DataFrame:
    return data.read_gold(name)


@st.cache_data(show_spinner=False)
def load_models() -> dict:
    return data.model_reports()


@st.cache_data(show_spinner=False)
def load_quality() -> dict:
    return data.quality_reports()


@st.cache_data(show_spinner=False)
def load_missing() -> dict:
    return data.missing_reports()


@st.cache_data(show_spinner=False)
def load_roles_reports() -> dict:
    return data.role_reports()


@st.cache_data(show_spinner="Loading player roles…")
def load_roles(tag: str) -> pd.DataFrame:
    return data.player_roles(tag)


@st.cache_data(show_spinner=False)
def load_calibration(tag: str) -> pd.DataFrame:
    return data.calibration(tag)


@st.cache_data(show_spinner="Loading test-set predictions…")
def load_predictions(tag: str) -> pd.DataFrame:
    p = data.gold_path(f"xg_test_predictions_{tag}")
    return pd.read_parquet(p) if p.exists() else pd.DataFrame()


def footer() -> None:
    th.footer(ATTRIBUTION)


def ordered(leagues) -> list[str]:
    known = [lg for lg in th.LEAGUE_ORDER if lg in set(leagues)]
    return known + sorted(set(leagues) - set(known))


def wavg(df: pd.DataFrame, col: str, w: str = "matches") -> float:
    return float((df[col] * df[w]).sum() / df[w].sum()) if len(df) and df[w].sum() else float("nan")


def empty(msg: str) -> None:
    st.info(msg, icon="ℹ️")


# ---------------------------------------------------------------- guard
if not data.available():
    th.hero("Setup needed", "Football Spark Analytics",
            f"No gold tables were found in <code>{th.esc(data.gold_path(''))}</code>. Run the Spark pipeline first "
            "(README → <i>Run it on Windows</i>): download → bronze → clean → analytics → xg_model → player_roles.")
    footer()
    st.stop()

league_table = load("league_table")
leagues_all = ordered(league_table["league"].unique())

# ---------------------------------------------------------------- sidebar
with st.sidebar:
    st.markdown('<div class="fsa-brand"><div class="ball"></div><div><div class="t1">Football Spark Analytics</div>'
                '<div class="t2">Scouting &amp; analytics · 2015/16</div></div></div>', unsafe_allow_html=True)
    page = st.radio("Navigate", PAGES, format_func=lambda p: f"{PAGE_ICONS[p]}  {p}", key="page")
    st.markdown("**Leagues in view**")
    leagues = st.multiselect("Leagues in view", leagues_all, default=leagues_all, label_visibility="collapsed",
                             help="Applies to every page. Leagues & Teams and Match Center pick one league from these.")
    st.markdown('<div class="fsa-side-note">📅 Historical 2015/16 season · not live<br>⚡ Spark gold tables (Parquet)'
                '<br>📊 Data: StatsBomb Open Data</div>', unsafe_allow_html=True)

if not leagues:
    th.hero("No league selected", "Pick at least one league",
            "Use <b>Leagues in view</b> in the sidebar to choose one or more of the four 2015/16 leagues.")
    footer()
    st.stop()


def lt(name: str) -> pd.DataFrame:
    return data.filter_leagues(load(name), leagues)


def league_picker(key: str) -> str:
    return st.radio("League", ordered(leagues), horizontal=True, key=key,
                    help="Leagues listed here follow the sidebar selection.")


cmap = th.league_color_map(leagues_all)
cat_order = {"league": ordered(leagues)}


# ================================================================= OVERVIEW
def page_overview() -> None:
    comp = lt("league_comparison")
    th.hero("StatsBomb Open Data · 2015/16 · Apache Spark", "Football Spark Analytics",
            "5.3 million events from four leagues, processed with Spark and modelled with Spark MLlib.",
            [(lg, cmap[lg], clubs.flag_img(lg, 12)) for lg in ordered(leagues)] + [("Historical season · not live", None)])
    if comp.empty:
        empty("The league comparison table is empty for this selection.")
        return
    th.kpis([
        ("Matches", f"{int(comp.matches.sum()):,}", f"{len(comp)} leagues", "🏟️"),
        ("Goals", f"{int(comp.goals.sum()):,}", "final scores", "⚽"),
        ("Goals / gm", f"{comp.goals.sum() / comp.matches.sum():.2f}", "goals per match", "🥅"),
        ("xG / gm", f"{wavg(comp, 'xg_per_match'):.2f}", "StatsBomb", "🎯"),
        ("Shots / gm", f"{wavg(comp, 'shots_per_match'):.1f}", "shots per match", "👟"),
        ("Conversion", f"{wavg(comp, 'shot_conversion_pct'):.1f}%", "goals ÷ shots", "📈"),
        ("Pass acc.", f"{wavg(comp, 'pass_completion_pct'):.1f}%", "completed passes", "🔁"),
    ])

    th.section("The leagues")
    ts, ps, ha = lt("team_season"), lt("player_season"), lt("home_away")
    cards = []
    for lg in ordered(comp.league):
        c = comp[comp.league == lg].iloc[0]
        t = league_table[league_table.league == lg].sort_values("position")
        champ = t.iloc[0] if len(t) else None
        p = ps[ps.league == lg].sort_values("goals", ascending=False)
        top = p.iloc[0] if len(p) else None
        h = ha[ha.league == lg]
        cards.append(dict(
            name=lg, color=cmap[lg], tag="", flag=clubs.flag_img(lg, 14),
            crest=clubs.crest_img(champ.team, 38) if champ is not None else "",
            champion=champ.team if champ is not None else "–",
            champ_sub=f"Champion · {int(champ.points)} pts" if champ is not None else "",
            scorer=(f"<b>{th.esc(top.player)}</b> · {int(top.goals)} goals" if top is not None else "–"),
            stats=[("matches", f"{int(c.matches)}"), ("goals/gm", f"{c.goals_per_match:.2f}"),
                   ("home win", f"{h.iloc[0].home_win_pct:.0f}%" if len(h) else "–")]))
    th.league_cards(cards)

    th.section("League comparison", "per match")
    metrics = [("goals_per_match", "Goals", ".2f"), ("xg_per_match", "xG", ".2f"),
               ("shots_per_match", "Shots", ".1f"), ("shot_conversion_pct", "Conversion %", ".1f"),
               ("pass_completion_pct", "Pass accuracy %", ".1f"), ("header_shot_pct", "Headers % of shots", ".1f")]
    fig = make_subplots(rows=1, cols=len(metrics), subplot_titles=[m[1] for m in metrics], horizontal_spacing=0.04)
    c2 = comp.set_index("league").loc[ordered(comp.league)].reset_index()
    for i, (col, lab, fmt) in enumerate(metrics, 1):
        fig.add_trace(go.Bar(x=[SHORT.get(lg, lg) for lg in c2.league], y=c2[col], customdata=c2.league, marker_color=[cmap[lg] for lg in c2.league],
                             text=[format(v, fmt) for v in c2[col]], textposition="outside",
                             textfont=dict(color=th.TEXT, size=11), cliponaxis=False,
                             hovertemplate="%{customdata}<br>" + lab + ": %{y:" + fmt + "}<extra></extra>", showlegend=False),
                      row=1, col=i)
        fig.update_yaxes(showticklabels=False, showgrid=False, range=[0, c2[col].max() * 1.22], row=1, col=i)
        fig.update_xaxes(tickfont=dict(size=11), row=1, col=i)
    fig.update_annotations(font=dict(size=12, color=th.MUTED))
    fig.update_layout(margin=dict(l=10, r=24, b=34))
    st.plotly_chart(th.style(fig, height=330), width="stretch")
    with st.expander("Table · PL = Premier League, LL = La Liga, SA = Serie A, L1 = Ligue 1"):
        st.dataframe(comp.drop(columns=["competition_id"]).set_index("league").T, width="stretch")

    left, right = st.columns(2)
    with left:
        gt = lt("goal_timing").sort_values("interval_start").copy()
        if gt.empty:
            empty("No goal-timing data.")
        else:
            gt["share"] = 100 * gt.goals / gt.groupby("league").goals.transform("sum")
            fig = px.line(gt, x="interval", y="share", color="league", markers=True, color_discrete_map=cmap,
                          category_orders=cat_order, custom_data=["goals"],
                          labels={"share": "% of the league's goals", "interval": "Minute interval"})
            fig.update_traces(line_width=2, marker_size=8,
                              hovertemplate="%{x}: %{y:.1f}% of goals (%{customdata[0]} goals)<extra>%{fullData.name}</extra>")
            fig.add_hline(y=100 / 6, line_dash="dot", line_color=th.FAINT, annotation_text="even spread (16.7%)",
                          annotation_position="top left", annotation_font_color=th.MUTED)
            st.plotly_chart(th.style(fig, 380, "Goal timing"), width="stretch")
    with right:
        if ha.empty:
            empty("No home/away data.")
        else:
            h2 = ha.set_index("league").loc[ordered(ha.league)].reset_index()
            fig = go.Figure()
            for col, name, color in [("home_win_pct", "Home win", th.HOME), ("draw_pct", "Draw", th.DRAW),
                                     ("away_win_pct", "Away win", th.AWAY)]:
                fig.add_trace(go.Bar(y=h2.league, x=h2[col], name=name, orientation="h", marker_color=color,
                                     text=[f"{v:.0f}%" for v in h2[col]], textposition="inside",
                                     insidetextanchor="middle", textfont=dict(color="white"),
                                     marker_line_color=th.NAVY_800, marker_line_width=2,
                                     hovertemplate="%{y}: %{x:.1f}% " + name.lower() + "s<extra></extra>"))
            fig.update_layout(barmode="stack", xaxis_title="% of matches", yaxis=dict(autorange="reversed"))
            st.plotly_chart(th.style(fig, 380, "Home advantage"), width="stretch")

    th.section("Key findings", "computed live · details in 💡 Findings")
    found = data.insights(ts, ha, lt("goal_timing"), lt("shot_zones"), ps, comp)
    cols = st.columns(2)
    for i, f in enumerate(found[:4]):
        with cols[i % 2]:
            th.finding(f["kicker"], f["title"], f["body"], f["source"], compact=True)


# ================================================================= LEAGUES & TEAMS
def page_leagues() -> None:
    th.hero("Leagues & Teams", "Standings and the title race", "Final tables, xG and form built with Spark SQL.")
    league = league_picker("lt_league")
    th.banner(f"{clubs.flag_img(league, 18)} {th.esc(league)} · 2015/16")
    tbl = league_table[league_table.league == league].sort_values("position")
    season = load("team_season")
    season = season[season.league == league]
    if tbl.empty or season.empty:
        empty(f"No team data for {league}.")
        return
    merged = tbl.merge(season[["team", "xg", "xg_against", "xg_diff", "goals_minus_xg", "avg_possession_pct",
                               "pass_completion_pct", "shots"]], on="team", how="left")
    champ = merged.iloc[0]
    best_xg = merged.sort_values("xg_diff", ascending=False).iloc[0]
    th.kpis([
        ("Champion", champ.team, f"{int(champ.points)} pts · GD {int(champ.goal_difference):+d}", "🏆",
         f"{clubs.crest_img(champ.team, 28)}<span>{th.esc(champ.team)}</span>"),
        ("Matches", f"{int(tbl.played.sum() / 2):,}", "open data", "🏟️"),
        ("Goals", f"{int(tbl.goals_for.sum()):,}", f"{tbl.goals_for.sum() / (tbl.played.sum() / 2):.2f} per match", "⚽"),
        ("Best xG diff.", best_xg.team, f"{best_xg.xg_diff:+.1f} xG", "🎯",
         f"{clubs.crest_img(best_xg.team, 28)}<span>{th.esc(best_xg.team)}</span>"),
        ("Title margin", f"{int(champ.points - merged.iloc[1].points)} pts", f"over {merged.iloc[1].team}", "📏"),
    ])
    if league == "Ligue 1":
        st.caption("ℹ️ 377 of 380 Ligue 1 matches are published, so six teams played 37.")

    th.section("Table", "hover column headers for definitions")
    merged["crest"] = merged.team.map(clubs.crest_uri)
    show = merged[["position", "crest", "team", "played", "won", "drawn", "lost", "goals_for", "goals_against",
                   "goal_difference", "points", "xg", "xg_against", "xg_diff"]].rename(columns={
                       "position": "#", "crest": "", "team": "Team", "played": "P", "won": "W", "drawn": "D", "lost": "L",
                       "goals_for": "GF", "goals_against": "GA", "goal_difference": "GD", "points": "Pts",
                       "xg": "xG", "xg_against": "xGA", "xg_diff": "xGD"})
    st.dataframe(show, hide_index=True, width="stretch", height=35 * len(show) + 40, column_config={
        "": st.column_config.ImageColumn("", width="small"),
        "Pts": st.column_config.ProgressColumn("Pts", min_value=0, max_value=int(show.Pts.max()), format="%d",
                                               help="Points (3 for a win, 1 for a draw)"),
        "xG": st.column_config.NumberColumn("xG", format="%.1f", help="Expected goals created (StatsBomb xG)"),
        "xGA": st.column_config.NumberColumn("xGA", format="%.1f", help="Expected goals conceded"),
        "xGD": st.column_config.NumberColumn("xGD", format="%+.1f", help="xG − xGA"),
        "GD": st.column_config.NumberColumn("GD", format="%+d"),
    })

    left, right = st.columns(2)
    # label only the top four, bottom two and the biggest finishing outliers to keep the chart readable
    notable = set(tbl.team.head(4)) | set(tbl.team.tail(2)) | set(season.nlargest(2, "goals_minus_xg").team) \
        | set(season.nsmallest(2, "goals_minus_xg").team)
    short = season.team.where(season.team.isin(notable), "")
    with left:
        fig = px.scatter(season, x="xg", y="goals_for", text=short, size="points", size_max=26,
                         labels={"xg": "xG for (StatsBomb)", "goals_for": "Goals for"},
                         custom_data=["team", "points", "goals_minus_xg"])
        m = float(max(season.xg.max(), season.goals_for.max())) * 1.05
        fig.add_trace(go.Scatter(x=[0, m], y=[0, m], mode="lines", line=dict(dash="dot", color=th.FAINT),
                                 name="goals = xG", hoverinfo="skip"))
        fig.update_traces(selector=dict(mode="markers+text"), marker_color=cmap[league], textposition="top center",
                          textfont=dict(size=10, color=th.MUTED), marker_line_color=th.NAVY_800, marker_line_width=2,
                          hovertemplate="<b>%{customdata[0]}</b><br>xG %{x:.1f} · goals %{y}<br>"
                                        "goals − xG %{customdata[2]:+.1f} · %{customdata[1]} pts<extra></extra>",
                          showlegend=False)
        st.plotly_chart(th.style(fig, 460, "Goals vs xG"), width="stretch")
    with right:
        r = season.points.corr(season.xg_diff)
        fig = px.scatter(season, x="xg_diff", y="points", text=short, custom_data=["team"],
                         labels={"xg_diff": "xG difference (xG − xGA)", "points": "Points"})
        k, b = np.polyfit(season.xg_diff, season.points, 1)
        xs = np.linspace(season.xg_diff.min(), season.xg_diff.max(), 2)
        fig.add_trace(go.Scatter(x=xs, y=k * xs + b, mode="lines", line=dict(color=th.LIME, width=2, dash="dot"),
                                 name=f"linear fit (r = {r:.2f})", hoverinfo="skip"))
        fig.update_traces(selector=dict(mode="markers+text"), marker=dict(size=11, color=cmap[league],
                                                                          line=dict(color=th.NAVY_800, width=2)),
                          textposition="top center", textfont=dict(size=10, color=th.MUTED), showlegend=False,
                          hovertemplate="<b>%{customdata[0]}</b><br>xGD %{x:+.1f} · %{y} pts<extra></extra>")
        st.plotly_chart(th.style(fig, 460, f"xG difference vs points · r = {r:.2f}"), width="stretch")

    th.section("Head to head")
    teams = list(tbl.team)
    c1, c2 = st.columns(2)
    a = c1.selectbox("Team A", teams, index=0, key="cmp_a")
    b = c2.selectbox("Team B", teams, index=1 if len(teams) > 1 else 0, key="cmp_b")
    A, B = merged[merged.team == a].iloc[0], merged[merged.team == b].iloc[0]
    rows = [("Position", A.position, B.position, "{:.0f}"), ("Points", A.points, B.points, "{:.0f}"),
            ("Goals for", A.goals_for, B.goals_for, "{:.0f}"), ("Goals against", A.goals_against, B.goals_against, "{:.0f}"),
            ("xG for", A.xg, B.xg, "{:.1f}"), ("xG against", A.xg_against, B.xg_against, "{:.1f}"),
            ("Shots", A.shots, B.shots, "{:.0f}"), ("Possession %", A.avg_possession_pct, B.avg_possession_pct, "{:.1f}"),
            ("Pass completion %", A.pass_completion_pct, B.pass_completion_pct, "{:.1f}")]
    l2, r2 = st.columns([1, 1])
    with l2:
        th.compare_rows(rows, th.CMP[0], th.CMP[1], header=(a, b),
                        header_icons=(clubs.crest_img(a, 26), clubs.crest_img(b, 26)))
    form = load("team_form")
    form = form[form.league == league]
    with r2:
        sel = form[form.team.isin([a, b])].sort_values("match_no")
        fig = px.line(sel, x="match_no", y="cum_points", color="team", color_discrete_map={a: th.CMP[0], b: th.CMP[1]},
                      labels={"match_no": "Match number", "cum_points": "Points"})
        fig.update_traces(line_width=2.5)
        st.plotly_chart(th.style(fig, 400, "Points race"), width="stretch")

    th.section("Season progression")
    metric_names = {"cum_points": "Cumulative points", "position_after": "League position",
                    "form_points_last5": "Points in last 5 matches", "form_xg_diff_last5": "xG difference, last 5"}
    c1, c2 = st.columns([2, 3])
    sel_teams = c1.multiselect("Teams", sorted(form.team.unique()), default=list(tbl.team.head(4)), key="prog_teams")
    metric = c2.radio("Metric", list(metric_names), format_func=metric_names.get, horizontal=True, key="prog_metric")
    sel = form[form.team.isin(sel_teams)].sort_values("match_no")
    if sel.empty:
        empty("Pick one or more teams to draw their season.")
    else:
        fig = px.line(sel, x="match_no", y=metric, color="team", markers=True,
                      color_discrete_sequence=th.ROLE_COLORS, labels={"match_no": "Match number", metric: metric_names[metric]},
                      custom_data=["opponent", "venue", "goals_for", "goals_against"])
        fig.update_traces(line_width=2, marker_size=6,
                          hovertemplate="Match %{x}: %{customdata[1]} v %{customdata[0]} "
                                        "%{customdata[2]}–%{customdata[3]}<br>" + metric_names[metric]
                                        + ": %{y}<extra>%{fullData.name}</extra>")
        if metric == "position_after":
            fig.update_yaxes(autorange="reversed")
        st.plotly_chart(th.style(fig, 420), width="stretch")

    th.section("Pass network", "season level")
    c1, c2 = st.columns([2, 3])
    team = c1.selectbox("Team", teams, key="pn_team")
    pn = load("pass_network")
    pn = pn[(pn.league == league) & (pn.team == team)]
    if pn.empty:
        empty("No pass network for this team.")
        return
    hi = int(max(16, pn.passes.max()))
    min_p = c2.slider("Minimum passes between a pair", 15, hi, min(30, hi), key="pn_min",
                      help="Only passer → receiver pairs with at least this many completed passes are drawn.")
    pn = pn[pn.passes >= min_p]
    fig = pitch(height=540)
    mx = max(pn.passes.max(), 1) if len(pn) else 1
    for row in pn.itertuples():
        fig.add_trace(go.Scatter(x=[row.x, row.recipient_x], y=[row.y, row.recipient_y], mode="lines",
                                 line=dict(width=1 + row.passes / mx * 8, color=th.LIME), opacity=0.55,
                                 hoverinfo="text", showlegend=False,
                                 text=f"{row.player} → {row.recipient}: {row.passes} passes"))
    nodes = pn.groupby("player").agg(x=("x", "mean"), y=("y", "mean"), passes=("passes", "sum")).reset_index()
    if len(nodes):
        fig.add_trace(go.Scatter(x=nodes.x, y=nodes.y, mode="markers+text", text=nodes.player.str.split().str[-1],
                                 textposition="top center", textfont=dict(color="white", size=11),
                                 marker=dict(size=12 + nodes.passes / max(nodes.passes.max(), 1) * 18, color=th.NAVY_900,
                                             line=dict(color=th.LIME, width=2.5)),
                                 hovertext=nodes.player + ": " + nodes.passes.astype(str) + " passes in drawn links",
                                 hoverinfo="text", name="Average pass position"))
    st.plotly_chart(th.style(fig, 540, f"{team} · attacking →"), width="stretch")
    st.caption("Line width = passes between two players · node = average pass position.")


# ================================================================= SCOUTING CENTER
PROFILE = [
    ("Attacking", ["goals_p90", "npxg_p90", "shots_p90", "dribbles_p90"]),
    ("Creating", ["key_passes_p90", "assists_p90", "progressive_passes_p90", "pass_completion_pct"]),
    ("Defending", ["pressures_p90", "interceptions_p90", "ball_recoveries_p90", "clearances_p90"]),
]


def _fmt(v: float, col: str) -> str:
    return f"{v:.1f}%" if col.endswith("_pct") else (f"{v:.2f}" if col.endswith("_p90") else f"{v:,.0f}")


def page_players() -> None:
    th.hero("Scouting Center", "Find, rank and compare players", "Per-90 output and KMeans roles for every player.")
    ps = lt("player_season").copy()
    if ps.empty:
        empty("No player data for this selection.")
        return
    ps["clearances_p90"] = np.where(ps.minutes > 0, ps.clearances * 90 / ps.minutes.replace(0, np.nan), np.nan)
    ps["group"] = ps.position.map(data.position_group)

    c = st.columns([2, 2, 2, 2, 3])
    min_minutes = c[0].slider("Minimum minutes", 0, 3420, 900, step=90, key="pl_min",
                              help="Per-90 numbers are unstable for players with few minutes.")
    group = c[1].selectbox("Position group", ["All", "Forward", "Midfielder", "Defender", "Goalkeeper"], key="pl_group")
    team = c[2].selectbox("Team", ["All"] + sorted(ps.team.unique()), key="pl_team")
    query = c[4].text_input("🔍 Search player", "", placeholder="e.g. Vardy", key="pl_search")
    f = ps[ps.minutes >= min_minutes]
    if group != "All":
        f = f[f.group == group]
    if team != "All":
        f = f[f.team == team]
    if query.strip():
        f = f[f.player.str.contains(query.strip(), case=False, regex=False)]
    rank_opts = ["goals", "npxg", "npg_minus_npxg", "assists", "key_passes", "goals_p90", "npxg_p90", "shots_p90",
                 "key_passes_p90", "progressive_passes_p90", "dribbles_p90", "pressures_p90", "interceptions_p90",
                 "ball_recoveries_p90", "clearances_p90", "pass_completion_pct"]
    metric = c[3].selectbox("Rank by", rank_opts, format_func=LABELS.get, key="pl_metric")
    st.markdown(f'<span class="fsa-note">👥 {len(f):,} players</span>', unsafe_allow_html=True)
    if f.empty:
        empty("No player matches these filters. Lower the minimum minutes or clear the search.")
        return

    th.section("Top players", LABELS[metric])
    top = f.sort_values(metric, ascending=False)
    roles_rep = load_roles_reports()
    rtag = data.tag_for(leagues, roles_rep) if roles_rep else None
    roles = data.filter_leagues(load_roles(rtag), leagues) if rtag else pd.DataFrame()
    role_of = dict(zip(roles.player_id, roles.role.map(th.pretty))) if not roles.empty else {}
    cards = []
    for r in top.head(4).itertuples():
        cards.append(dict(name=r.player, team=r.team, sub=f"{r.position or '–'}", crest=clubs.crest_img(r.team, 20),
                          role=role_of.get(r.player_id, ""), big=_fmt(getattr(r, metric), metric),
                          big_label=LABELS[metric],
                          mini=[("goals", f"{int(r.goals)}"), ("npxG", f"{r.npxg:.1f}"), ("min", f"{int(r.minutes):,}")]))
    th.player_cards(cards)

    t15 = top.head(15)
    fig = px.bar(t15, x=metric, y="player", color="league", orientation="h", color_discrete_map=cmap,
                 category_orders=cat_order, custom_data=["team", "minutes"],
                 labels={metric: LABELS[metric], "player": ""})
    fig.update_yaxes(categoryorder="array", categoryarray=list(t15.player[::-1]))
    fig.update_traces(hovertemplate="<b>%{y}</b> (%{customdata[0]})<br>" + LABELS[metric]
                      + ": %{x}<br>%{customdata[1]:,.0f} minutes<extra>%{fullData.name}</extra>",
                      marker_line_color=th.NAVY_800, marker_line_width=2)
    st.plotly_chart(th.style(fig, 470, "Top 15"), width="stretch")

    th.section("Scouting profile", "percentile vs same position group")
    peers_base = ps[ps.minutes >= min_minutes]
    names = top.player + " · " + top.team
    pick = st.columns(2)
    p1 = pick[0].selectbox("Player", list(names), key="sc_p1")
    p2 = pick[1].selectbox("Compare with (optional)", ["—"] + list(names), key="sc_p2")
    cols = st.columns(2)
    for slot, label in zip(cols, [p1, p2]):
        if label == "—":
            with slot:
                st.markdown('<div class="fsa-prof"><div class="sub">Choose a second player to compare side by side.'
                            '</div></div>', unsafe_allow_html=True)
            continue
        row = top[names == label].iloc[0]
        peers = peers_base[peers_base.group == row.group]
        groups = []
        for g, mets in PROFILE:
            items = []
            for m in mets:
                v = row[m]
                pct = float((peers[m] < v).mean() * 100) if len(peers) and pd.notna(v) else 0.0
                items.append((LABELS[m], _fmt(v, m) if pd.notna(v) else "–", pct))
            groups.append((g, items))
        role = role_of.get(row.player_id)
        sub = (f"{row.team} · {row.position or '–'} · {int(row.minutes):,} min"
               + (f" · {role}" if role else "") + f" · vs {len(peers)} {row.group.lower()}s")
        with slot:
            th.profile(row.player, sub, groups, color=th.CMP[0] if slot is cols[0] else th.CMP[1],
                       crest=clubs.crest_img(row.team, 30))
    st.caption("Bar and grey number = percentile (0–100) · white number = player value.")

    th.section("Player roles", "MLlib KMeans · 11 per-90 features")
    if not roles_rep or roles.empty:
        empty("Run `python src/player_roles.py --leagues PL LL SA L1` to add KMeans player roles.")
    else:
        rr = roles_rep[rtag]
        sil = rr["silhouette_by_k"][str(rr["best_k"])]
        st.markdown(f'<span class="fsa-note" title="Labels list the features where each cluster centre is furthest '
                    f'above average. A silhouette near 0.4 means roles overlap.">{rr["players"]:,} players '
                    f'({rr["min_minutes"]:.0f}+ min) · k = <b>{rr["best_k"]}</b> by silhouette ({sil:.3f}) ⓘ</span>',
                    unsafe_allow_html=True)
        roles = roles.assign(role=roles.role.map(th.pretty))
        for c in rr["clusters"]:
            c["label"] = th.pretty(c["label"])
        role_colors = {c["label"]: th.ROLE_COLORS[i % len(th.ROLE_COLORS)] for i, c in enumerate(rr["clusters"])}
        rcards = st.columns(len(rr["clusters"]))
        for col, c in zip(rcards, rr["clusters"]):
            in_view = int((roles.cluster == c["cluster"]).sum())
            col.markdown(f'<div class="fsa-card" style="border-top:3px solid {role_colors[c["label"]]}">'
                         f'<div class="tag">Cluster {c["cluster"]}</div><div class="name">{th.esc(c["label"])}</div>'
                         f'<div class="champ">{c["players"]} players ({in_view} in view)<br>'
                         f'<span class="fsa-note">e.g. {th.esc(", ".join(c["examples"][:3]))}</span></div></div>',
                         unsafe_allow_html=True)
        feats = rr["features"]
        a1, a2 = st.columns(2)
        xf = a1.selectbox("x axis", feats, index=feats.index("npxg_p90") if "npxg_p90" in feats else 0,
                          format_func=lambda c: LABELS.get(c, c), key="rx")
        yf = a2.selectbox("y axis", feats, index=feats.index("pressures_p90") if "pressures_p90" in feats else 1,
                          format_func=lambda c: LABELS.get(c, c), key="ry")
        left, right = st.columns([3, 2])
        with left:
            fig = px.scatter(roles, x=xf, y=yf, color="role", color_discrete_map=role_colors, hover_name="player",
                             custom_data=["team", "position", "minutes"],
                             labels={xf: LABELS.get(xf, xf), yf: LABELS.get(yf, yf), "role": "Role"})
            fig.update_traces(marker=dict(size=8, opacity=0.8, line=dict(color=th.NAVY_800, width=1)),
                              hovertemplate="<b>%{hovertext}</b><br>%{customdata[0]} · %{customdata[1]}<br>"
                                            "%{customdata[2]:,.0f} min<br>x %{x:.2f} · y %{y:.2f}<extra></extra>")
            fig.update_layout(legend=dict(y=1.02))
            st.plotly_chart(th.style(fig, 470, "Players by role"), width="stretch")
        with right:
            z = pd.DataFrame({f"Cluster {c['cluster']}": c["centroid_z"] for c in rr["clusters"]})
            z.index = [LABELS.get(c, c).replace(" per 90", "") for c in z.index]
            fig = go.Figure(go.Heatmap(z=z.values, x=list(z.columns), y=list(z.index), zmid=0,
                                       text=[[f"{v:+.1f}" for v in row] for row in z.values], texttemplate="%{text}",
                                       colorscale=[[0, "#2b6cb0"], [0.5, "#2a3550"], [1, "#d9701f"]],
                                       colorbar=dict(title="z", thickness=10),
                                       hovertemplate="%{y}<br>%{x}: %{z:+.2f} SD from average<extra></extra>"))
            fig.update_yaxes(tickfont=dict(size=11), autorange="reversed")
            st.plotly_chart(th.style(fig, 470, "Cluster centres (z-score)"), width="stretch")

    th.section("Shot map", "size = xG")
    who = st.selectbox("Player", list(names), key="shot_player")
    prow = top[names == who].iloc[0]
    sm = load("shots_map")
    sm = sm[(sm.player_id == prow.player_id) & sm.league.isin(leagues)] if "player_id" in sm.columns else \
        sm[(sm.player == prow.player) & sm.league.isin(leagues)]
    if sm.empty:
        empty(f"{prow.player} has no shots in the selected leagues.")
        return
    fig = pitch(half=True, height=470)
    for goal, g in sm.groupby("is_goal"):
        fig.add_trace(go.Scatter(x=g.x, y=g.y, mode="markers", name="Goal" if goal else "No goal",
                                 marker=dict(size=7 + g.statsbomb_xg * 32, color=th.GOAL if goal else th.NO_GOAL,
                                             opacity=0.95 if goal else 0.7, line=dict(width=1.5, color=th.NAVY_900),
                                             symbol="circle"),
                                 text=g.apply(lambda r: f"{r.home_team} v {r.away_team}, {r.minute}'<br>"
                                              f"xG {r.statsbomb_xg:.2f} · {r.body_part} · {r.outcome}", axis=1),
                                 hoverinfo="text"))
    left, right = st.columns([3, 1])
    left.plotly_chart(th.style(fig, 470, f"{prow.player} · {prow.team}"), width="stretch")
    with right:
        th.kpis([("Shots", f"{len(sm)}", "all shots", "👟"), ("Goals", f"{int(sm.is_goal.sum())}", "incl. penalties", "⚽"),
                 ("xG", f"{sm.statsbomb_xg.sum():.1f}", "StatsBomb", "🎯"),
                 ("xG / shot", f"{sm.statsbomb_xg.mean():.2f}", "chance quality", "📐")])


# ================================================================= MATCH CENTER
def page_matches() -> None:
    th.hero("Match Center", "Relive any 2015/16 match", "Score, stats, shot map and xG race.")
    league = league_picker("mc_league")
    th.banner(f"{clubs.flag_img(league, 18)} {th.esc(league)}")
    tms = load("team_match_stats")
    tms = tms[tms.league == league]
    if tms.empty:
        empty(f"No match data for {league}.")
        return
    home = tms[tms.venue == "home"].copy()
    home["label"] = ("MW" + home.match_week.astype(str) + " · " + home.match_date.astype(str) + " · " + home.team + " "
                     + home.goals_for.astype(str) + "–" + home.goals_against.astype(str) + " " + home.opponent)
    c = st.columns([2, 3])
    team = c[0].selectbox("Team", ["All"] + sorted(tms.team.unique()), key="mc_team")
    if team != "All":
        home = home[(home.team == team) | (home.opponent == team)]
    home = home.sort_values(["match_date", "label"])
    choice = c[1].selectbox("Match", list(home.label), key="mc_match")
    if not choice:
        empty("No match for this filter.")
        return
    mrow = home[home.label == choice].iloc[0]
    both = tms[tms.match_id == mrow.match_id].set_index("venue")
    H, A = both.loc["home"], both.loc["away"]
    th.scoreboard(mrow.team, mrow.opponent, int(H.goals_for), int(A.goals_for),
                  f"{league} · matchweek {int(mrow.match_week)} · {mrow.match_date}",
                  f"xG {H.xg:.2f} – {A.xg:.2f}", clubs.crest_img(mrow.team, 46), clubs.crest_img(mrow.opponent, 46))

    left, right = st.columns([1, 1])
    with left:
        th.section("Match stats")
        th.compare_rows([
            ("Goals", H.goals_for, A.goals_for, "{:.0f}"), ("xG", H.xg, A.xg, "{:.2f}"),
            ("Non-penalty xG", H.npxg, A.npxg, "{:.2f}"), ("Shots", H.shots, A.shots, "{:.0f}"),
            ("On target", H.shots_on_target, A.shots_on_target, "{:.0f}"),
            ("Possession %", H.possession_pct, A.possession_pct, "{:.0f}"),
            ("Passes", H.passes, A.passes, "{:.0f}"),
            ("Pass completion %", H.pass_completion_pct, A.pass_completion_pct, "{:.0f}"),
            ("Progressive passes", H.progressive_passes, A.progressive_passes, "{:.0f}"),
        ], th.HOME, th.AWAY, header=(mrow.team, mrow.opponent),
            header_icons=(clubs.crest_img(mrow.team, 24), clubs.crest_img(mrow.opponent, 24)))
        st.caption("Possession = share of on-ball events.")
    sm = load("shots_map")
    sm = sm[sm.match_id == mrow.match_id].sort_values(["period", "minute", "second"]).copy()
    with right:
        th.section("Shot map", "home → · away ← · ★ goal")
        if sm.empty:
            empty("No shots recorded for this match.")
        else:
            fig = pitch(height=430)
            for t, g in sm.groupby("team"):
                is_home = t == mrow.team
                fig.add_trace(go.Scatter(
                    x=g.x if is_home else 120 - g.x, y=g.y if is_home else 80 - g.y, mode="markers", name=t,
                    marker=dict(size=8 + g.statsbomb_xg * 30, color=th.HOME if is_home else th.AWAY,
                                symbol=["star" if bool(v) else "circle" for v in g.is_goal],
                                line=dict(width=1.5, color="white")),
                    text=g.apply(lambda r: f"{r.player} {r.minute}'<br>xG {r.statsbomb_xg:.2f} · {r.outcome}", axis=1),
                    hoverinfo="text"))
            st.plotly_chart(th.style(fig, 430), width="stretch")

    if not sm.empty:
        th.section("xG race", "★ goal")
        sm["t"] = sm.minute + sm.second / 60
        end = max(95.0, float(sm.t.max()) + 1)
        fig = go.Figure()
        for t in [mrow.team, mrow.opponent]:
            g = sm[sm.team == t].sort_values("t")
            color = th.HOME if t == mrow.team else th.AWAY
            xs = [0] + list(g.t) + [end]
            ys = [0] + list(g.statsbomb_xg.cumsum()) + [g.statsbomb_xg.sum()]
            fig.add_trace(go.Scatter(x=xs, y=ys, line_shape="hv", name=t, line=dict(color=color, width=2.5),
                                     hovertemplate="%{x:.0f}': %{y:.2f} xG<extra>" + t + "</extra>"))
            goals = g[g.is_goal.astype(bool)]
            if len(goals):
                fig.add_trace(go.Scatter(x=goals.t, y=g.statsbomb_xg.cumsum()[goals.index], mode="markers",
                                         marker=dict(symbol="star", size=16, color=color, line=dict(color="white", width=1)),
                                         text=goals.player + " " + goals.minute.astype(str) + "'", hoverinfo="text",
                                         showlegend=False))
        fig.add_vline(x=45, line_dash="dot", line_color=th.FAINT, annotation_text="HT", annotation_font_color=th.MUTED)
        fig.update_layout(xaxis_title="Minute", yaxis_title="Cumulative xG")
        st.plotly_chart(th.style(fig, 360), width="stretch")
        with st.expander(f"All {len(sm)} shots"):
            st.dataframe(sm[["period", "minute", "team", "player", "shot_type", "body_part", "outcome",
                             "statsbomb_xg", "distance"]].rename(columns={"statsbomb_xg": "xG", "distance": "distance (yd)"}),
                         width="stretch", hide_index=True,
                         column_config={"xG": st.column_config.NumberColumn(format="%.2f"),
                                        "distance (yd)": st.column_config.NumberColumn(format="%.1f")})


# ================================================================= xG ANALYTICS
def page_xg() -> None:
    th.hero("xG Analytics", "Our expected-goals model (Spark MLlib)",
            "<b>xG</b> = the probability a shot becomes a goal, from what is known when it is struck.")
    models = load_models()
    if not models:
        empty("No model report found. Run `python src/xg_model.py --leagues PL LL SA L1`.")
        return
    tags = sorted(models, key=len, reverse=True)
    tag = st.radio("Model run", tags, horizontal=True, key="xg_tag",
                   format_func=lambda t: "Four leagues (PL, LL, SA, L1)" if t == "PL_LL_SA_L1" else t.replace("_", ", "),
                   help="Each run trains and tests on the leagues in its name.")
    rep = models[tag]
    d, m = rep["data"], rep["metrics_test"]
    best = rep["best_model"]
    bm, base, sb = m[best], m.get("baseline_constant_rate", {}), m.get("statsbomb_xg_benchmark", {})
    th.kpis([
        ("Best model", th.MODEL_NAMES.get(best, best).replace("Logistic regression", "Logistic reg."),
         "lowest test log loss", "🏅"),
        ("ROC-AUC", f"{bm['roc_auc']:.3f}", f"StatsBomb {sb.get('roc_auc', float('nan')):.3f}", "📈"),
        ("Log loss", f"{bm['log_loss']:.3f}", f"base rate {base.get('log_loss', float('nan')):.3f}", "📉"),
        ("Brier", f"{bm['brier']:.4f}", f"StatsBomb {sb.get('brier', float('nan')):.4f}", "🎯"),
        ("Test shots", f"{d['test_shots']:,}", f"{d['test_matches']} unseen matches", "👟"),
        ("Leaked matches", f"{d['matches_in_both']}", "in train and test", "🔒"),
    ])

    th.section("Method")
    c = st.columns(3)
    with c[0]:
        th.finding("1 · Data", f"{d['shots_non_penalty']:,} non-penalty shots",
                   f"Goal = 1, no goal = 0 · train {d['train_shots']:,} shots / {d['train_matches']} matches")
    with c[1]:
        th.finding("2 · No leakage", "Split by match, not by shot",
                   "~20% of matches held out · match-based CV folds · StatsBomb xG only a benchmark, never a feature")
    with c[2]:
        th.finding("3 · Models", "LR vs Random Forest vs GBT",
                   "MLlib Pipeline + CrossValidator (3 folds) · chosen by test log loss (xG is a probability)")

    th.section("Model comparison", "test set")
    order = [k for k in ["logistic_regression", "gradient_boosted_trees", "random_forest", "statsbomb_xg_benchmark",
                         "baseline_constant_rate"] if k in m]
    mt = pd.DataFrame([{"model": k, **m[k]} for k in order])
    fig = make_subplots(rows=1, cols=3, subplot_titles=["ROC-AUC ↑", "Log loss ↓", "Brier ↓"], horizontal_spacing=0.08)
    for i, col in enumerate(["roc_auc", "log_loss", "brier"], 1):
        fig.add_trace(go.Bar(x=[th.MODEL_SHORT.get(k, k) for k in mt.model], y=mt[col],
                             customdata=[th.MODEL_NAMES.get(k, k) for k in mt.model],
                             marker_color=[th.LIME if k == best else th.MODEL_COLORS.get(k, th.MUTED) for k in mt.model],
                             text=[f"{v:.3f}" for v in mt[col]], textposition="outside", cliponaxis=False,
                             textfont=dict(color=th.TEXT, size=11), showlegend=False,
                             hovertemplate="%{customdata}: %{y:.4f}<extra></extra>"), row=1, col=i)
        lo = 0.45 if col == "roc_auc" else 0
        fig.update_yaxes(range=[lo, mt[col].max() * 1.15], showgrid=False, showticklabels=False, row=1, col=i)
        fig.update_xaxes(tickfont=dict(size=11), row=1, col=i)
    fig.update_annotations(font=dict(size=12, color=th.MUTED))
    st.plotly_chart(th.style(fig, 380), width="stretch")
    fig.update_layout(margin=dict(r=24))
    st.caption("Lime = selected model · LR logistic regression · GBT gradient-boosted trees · RF random forest · "
               "SB StatsBomb benchmark · Base constant rate · AUC axis starts at 0.45")
    cols = [k for k in ["roc_auc", "pr_auc", "log_loss", "brier", "mean_pred", "goal_rate", "cv_auc_mean",
                        "fit_seconds"] if k in mt.columns]
    tbl = mt[["model"] + cols].copy()
    tbl["model"] = tbl.model.map(lambda k: th.MODEL_NAMES.get(k, k))
    with st.expander("Metrics table"):
        st.dataframe(tbl, hide_index=True, width="stretch", column_config={
            c: st.column_config.NumberColumn(c, format="%.4f" if c in ("log_loss", "brier") else "%.3f") for c in cols})

    left, right = st.columns(2)
    cal = load_calibration(tag)
    with left:
        if cal.empty:
            empty("No calibration table for this run.")
        else:
            fig = go.Figure()
            fig.add_trace(go.Scatter(x=[0, 1], y=[0, 1], mode="lines", line=dict(dash="dot", color=th.FAINT),
                                     name="perfect calibration", hoverinfo="skip"))
            for src, g in cal.groupby("source"):
                g = g.sort_values("mean_predicted")
                color = th.LIME if src == best else th.MODEL_COLORS.get(src, th.MUTED)
                size = g["shots"] if "shots" in g.columns else None
                fig.add_trace(go.Scatter(x=g.mean_predicted, y=g.observed_rate, mode="lines+markers",
                                         name=th.MODEL_NAMES.get(src, src), line=dict(color=color, width=2),
                                         marker=dict(size=9, color=color, line=dict(color=th.NAVY_800, width=2)),
                                         customdata=size,
                                         hovertemplate="predicted %{x:.3f} → observed %{y:.3f}"
                                                       + ("<br>%{customdata} shots" if size is not None else "")
                                                       + "<extra>%{fullData.name}</extra>"))
            fig.update_layout(xaxis_title="Mean predicted goal probability", yaxis_title="Observed goal rate",
                              xaxis_range=[0, 1], yaxis_range=[0, 1.05])
            st.plotly_chart(th.style(fig, 430, "Calibration"), width="stretch")
    with right:
        fi = pd.DataFrame(rep.get("feature_importance", [])).head(12)
        if fi.empty:
            empty("No feature importance in this report.")
        else:
            fi["feature"] = fi.feature.str.replace("_imp$", "", regex=True).str.replace("_ohe_", ": ", regex=False)
            fi["sign"] = np.where(fi.importance >= 0, "raises xG", "lowers xG")
            linear = best == "logistic_regression"
            fig = px.bar(fi[::-1], x="importance", y="feature", orientation="h",
                         color="sign" if linear else None,
                         color_discrete_map={"raises xG": th.LIME, "lowers xG": th.AWAY},
                         labels={"importance": "standardised coefficient" if linear else "importance", "feature": ""})
            fig.update_traces(hovertemplate="%{y}: %{x:+.3f}<extra></extra>")
            st.plotly_chart(th.style(fig, 430, "Feature effects" if linear else "Feature importance"), width="stretch")

    pred = load_predictions(tag)
    if not pred.empty:
        th.section("Our xG vs StatsBomb", f"{len(pred):,} test shots")
        p = pred.assign(result=pred.label.map({1: "Goal", 0: "No goal"}))
        fig = px.scatter(p, x="statsbomb_xg", y="xg_pred", color="result", opacity=0.55, render_mode="webgl",
                         color_discrete_map={"Goal": th.GOAL, "No goal": th.NO_GOAL},
                         labels={"xg_pred": "Our model", "statsbomb_xg": "StatsBomb xG", "result": ""})
        fig.add_trace(go.Scatter(x=[0, 1], y=[0, 1], mode="lines", line=dict(dash="dot", color=th.FAINT),
                                 name="agreement", hoverinfo="skip"))
        fig.update_traces(selector=dict(mode="markers"), marker_size=5)
        r = p.statsbomb_xg.corr(p.xg_pred)
        st.plotly_chart(th.style(fig, 430, f"Agreement · r = {r:.2f}"), width="stretch")

    with st.expander("Features used and excluded"):
        c1, c2 = st.columns(2)
        c1.dataframe(pd.DataFrame(rep["features"].items(), columns=["feature", "meaning"]), hide_index=True,
                     width="stretch")
        c2.dataframe(pd.DataFrame(rep["excluded"].items(), columns=["excluded", "why"]), hide_index=True,
                     width="stretch")


# ================================================================= DATA QUALITY
def page_quality() -> None:
    th.hero("Data Quality", "Every cleaning rule, counted per league", "Read from the pipeline's report, never assumed.")
    reps = load_quality()
    if not reps:
        empty("No data-quality report found. Run `python src/clean.py --leagues PL LL SA L1`.")
        return
    tags = sorted(reps, key=len, reverse=True)
    tag = st.radio("Report", tags, horizontal=True, key="dq_tag",
                   format_func=lambda t: "Four leagues" if t == "PL_LL_SA_L1" else t.replace("_", ", "))
    q = data.quality_frame(reps[tag])
    lcols = [c for c in ordered([c for c in q.columns if c in set(leagues_all) or c in th.LEAGUE_ORDER])]
    show_l = [c for c in lcols if c in leagues] or lcols
    get = q.set_index("check")

    def val(check: str, col: str = "total") -> int:
        return int(get.loc[check, col]) if check in get.index and col in get.columns and pd.notna(get.loc[check, col]) else 0

    th.kpis([
        ("Events", f"{val('events_raw_rows'):,}", "bronze → silver", "🗂️"),
        ("Matches", f"{val('matches_rows'):,}", "matches files", "🏟️"),
        ("Duplicates", f"{val('R1_duplicate_event_id'):,}", "R1 event ids", "🧬"),
        ("Mismatches", f"{val('R9_score_mismatch_matches'):,}", "R9 goals vs score", "✅"),
        ("Names fixed", f"{val('R10_team_name_standardised'):,}", "R10 event rows", "🏷️"),
        ("No frame", f"{val('R8_shots_without_freeze_frame'):,}",
         f"{val('R8b_of_which_penalties'):,} penalties", "📷"),
    ])

    th.section("Validation", "must be 0")
    must = q[q.action == "must be 0"]
    if not show_l:
        st.caption("This report has no per-league breakdown (older format); totals only.")
    rows_html = []
    for r in must.itertuples():
        cells = "".join(f"<td>{th.status_chip(getattr(r, '_asdict')().get(c, 0) == 0, format(int(r._asdict().get(c, 0)), ','))}</td>"
                        if c in q.columns else "<td>–</td>" for c in show_l)
        rows_html.append(f"<tr><td><b>{th.esc(r.check)}</b><br><span class='fsa-note'>{th.esc(r.description)}</span></td>"
                         f"{cells}<td>{th.status_chip(r.total == 0, format(int(r.total), ','))}</td></tr>")
    head = "".join(f"<th>{clubs.flag_img(c, 12)} {th.esc(c)}</th>" for c in show_l)
    st.markdown(f"<div class='fsa-cmp'><table style='width:100%;border-collapse:collapse'>"
                f"<thead><tr style='color:{th.MUTED};text-align:left'><th>Check</th>{head}<th>Total</th></tr></thead>"
                f"<tbody>{''.join(rows_html)}</tbody></table></div>", unsafe_allow_html=True)
    if val("R10_team_name_standardised"):
        by = {c: val("R10_team_name_standardised", c) for c in lcols}
        where = ", ".join(f"{k}: {v:,}" for k, v in by.items() if v) or "see report"
        st.caption(f"R10 fixed two-way spellings of Marseille and Caen ({where} rows), which had caused 14 R9 "
                   "mismatches.")

    th.section("Cleaning rules", "rows affected")
    rule_rows = q[~q.check.isin(must.check)].copy()
    tbl = rule_rows[["check"] + show_l + ["total", "action", "description"]]
    st.dataframe(tbl, hide_index=True, width="stretch", height=35 * len(tbl) + 40,
                 column_config={**{c: st.column_config.NumberColumn(c, format="localized") for c in show_l + ["total"]},
                                "check": st.column_config.TextColumn("check", width="medium")})

    if show_l:
        per = q[q.check.isin(["R2_location_clipped", "R3_negative_duration", "R5_pass_outcome_unknown",
                              "R7_system_events", "R8_shots_without_freeze_frame"])]
        base = get.loc["events_raw_rows", show_l] if "events_raw_rows" in get.index else None
        if base is not None and len(per):
            long = per.melt(id_vars=["check"], value_vars=show_l, var_name="league", value_name="rows")
            long["per_100k"] = long.apply(lambda r: 1e5 * r.rows / base[r.league] if base[r.league] else 0, axis=1)
            fig = px.bar(long, x="check", y="per_100k", color="league", barmode="group", color_discrete_map=cmap,
                         category_orders=cat_order, custom_data=["rows"],
                         labels={"per_100k": "rows per 100,000 events", "check": ""})
            fig.update_traces(hovertemplate="%{x}<br>%{y:.1f} per 100k events (%{customdata[0]:,} rows)"
                                            "<extra>%{fullData.name}</extra>",
                              marker_line_color=th.NAVY_800, marker_line_width=2)
            st.plotly_chart(th.style(fig, 400, "Per 100,000 events"), width="stretch")

    th.section("Missing values", "% null · silver tables")
    miss = load_missing().get(tag)
    if not miss:
        empty("This report has no per-column missing-value table. Re-run `src/clean.py` to generate it.")
    else:
        mv = pd.DataFrame(miss)
        mv = mv[mv.league.isin(show_l)]
        mv["field"] = mv.table + "." + mv.column
        piv = mv.pivot_table(index="field", columns="league", values="null_pct").reindex(columns=show_l)
        cnt = mv.pivot_table(index="field", columns="league", values="nulls").reindex(columns=show_l)
        fig = go.Figure(go.Heatmap(z=piv.values, x=list(piv.columns), y=list(piv.index), customdata=cnt.values,
                                   colorscale=[[0, th.NAVY_700], [0.02, "#1f4d3a"], [1, th.LIME]], zmin=0,
                                   text=[[f"{v:.1f}%" for v in row] for row in piv.values], texttemplate="%{text}",
                                   textfont=dict(size=11), colorbar=dict(title="% null", thickness=10),
                                   hovertemplate="%{y} · %{x}<br>%{z:.2f}% null (%{customdata:,} rows)<extra></extra>"))
        fig.update_yaxes(autorange="reversed", tickfont=dict(size=11))
        st.plotly_chart(th.style(fig, max(380, 24 * len(piv) + 120)), width="stretch")
        with st.expander("How each null is handled"):
            st.markdown("- **events.player / position**: system events (R7), excluded from player stats\n"
                        "- **events.duration**: instant events\n"
                        "- **events.x**: non-spatial events (substitutions, half start), kept null\n"
                        "- **shots.opponents_in_cone / gk_distance**: no freeze frame (penalties, R8); median-imputed "
                        "inside the xG pipeline\n"
                        "- **passes.recipient**: pass did not reach a team-mate\n"
                        "- **matches.referee / stadium**: metadata gaps, not used in any analysis")


# ================================================================= FINDINGS
def page_findings() -> None:
    th.hero("Findings", "What the 2015/16 season tells us", "Computed live from the gold tables for the leagues in view.")
    ts, ha, gt, sz = lt("team_season"), lt("home_away"), lt("goal_timing"), lt("shot_zones")
    ps, comp = lt("player_season"), lt("league_comparison")
    found = data.insights(ts, ha, gt, sz, ps, comp)
    if not found:
        empty("Not enough data for findings with this selection.")
        return
    cols = st.columns(2)
    for i, f in enumerate(found):
        with cols[i % 2]:
            th.finding(f["kicker"], f["title"], f["body"], f["source"])

    th.section("Evidence")
    left, right = st.columns(2)
    with left:
        if len(ts) > 2:
            fig = px.scatter(ts, x="xg_diff", y="points", color="league", color_discrete_map=cmap, category_orders=cat_order,
                             hover_name="team", labels={"xg_diff": "xG difference", "points": "Points"})
            fig.update_traces(marker=dict(size=10, line=dict(color=th.NAVY_800, width=1.5)),
                              hovertemplate="<b>%{hovertext}</b><br>xGD %{x:+.1f} · %{y} pts<extra>%{fullData.name}</extra>")
            k, b = np.polyfit(ts.xg_diff, ts.points, 1)
            xs = np.linspace(ts.xg_diff.min(), ts.xg_diff.max(), 2)
            fig.add_trace(go.Scatter(x=xs, y=k * xs + b, mode="lines", name="linear fit",
                                     line=dict(color=th.LIME, dash="dot"), hoverinfo="skip"))
            st.plotly_chart(th.style(fig, 420, f"xG difference vs points · {len(ts)} teams"), width="stretch")
    with right:
        if not sz.empty:
            z = sz.groupby(["league", "distance_band"], as_index=False)[["shots", "goals"]].sum()
            z["conv"] = 100 * z.goals / z.shots
            z["o"] = z.distance_band.str.extract(r"(\d+)").astype(float)
            z = z.sort_values("o")
            fig = px.line(z, x="distance_band", y="conv", color="league", markers=True, color_discrete_map=cmap,
                          category_orders={**cat_order, "distance_band": list(dict.fromkeys(z.distance_band))},
                          custom_data=["shots", "goals"], labels={"distance_band": "Distance to goal", "conv": "Conversion %"})
            fig.update_traces(line_width=2, marker_size=8,
                              hovertemplate="%{x}: %{y:.1f}% (%{customdata[1]} of %{customdata[0]} shots)"
                                            "<extra>%{fullData.name}</extra>")
            st.plotly_chart(th.style(fig, 420, "Conversion by distance"), width="stretch")
    if len(ts):
        t = ts.assign(gap=ts.goals_for - ts.xg).sort_values("gap")
        ext = pd.concat([t.head(6), t.tail(6)]).drop_duplicates("team")
        fig = px.bar(ext, x="gap", y="team", color="league", orientation="h", color_discrete_map=cmap,
                     category_orders=cat_order, labels={"gap": "Goals − xG", "team": ""}, custom_data=["goals_for", "xg"])
        fig.update_yaxes(categoryorder="array", categoryarray=list(ext.team))
        fig.update_traces(hovertemplate="<b>%{y}</b>: %{x:+.1f}<br>%{customdata[0]} goals from %{customdata[1]:.1f} xG"
                                        "<extra>%{fullData.name}</extra>",
                          marker_line_color=th.NAVY_800, marker_line_width=2)
        fig.add_vline(x=0, line_color=th.FAINT)
        st.plotly_chart(th.style(fig, 440, "Goals minus xG · biggest gaps"), width="stretch")
    models = load_models()
    for tag, rep in sorted(models.items(), key=lambda kv: len(kv[0]), reverse=True):
        best, m = rep["best_model"], rep["metrics_test"]
        th.finding("xG model", f"{th.MODEL_NAMES.get(best, best)} · test ROC-AUC {m[best]['roc_auc']:.3f} ({tag})",
                   f"Log loss {m[best]['log_loss']:.3f} vs {m['baseline_constant_rate']['log_loss']:.3f} for a constant "
                   f"base rate and {m['statsbomb_xg_benchmark']['log_loss']:.3f} for StatsBomb's commercial model, "
                   f"on {rep['data']['test_shots']:,} shots from matches the model never saw.",
                   f"reports/model/xg_metrics_{tag}.json")
    with st.expander("Plain-text findings (for the report)"):
        for s in data.key_findings(lt("league_table"), ts, ps, ha):
            st.markdown(f"- {s}")


PAGE_FUNCS = {"Overview": page_overview, "Leagues & Teams": page_leagues, "Scouting Center": page_players,
              "Match Center": page_matches, "xG Analytics": page_xg, "Data Quality": page_quality,
              "Findings": page_findings}
PAGE_FUNCS[page]()
footer()
