"""Football Spark Analytics dashboard (Streamlit).

Every number shown here is read from the gold tables and reports written by the
PySpark pipeline (src/bronze.py -> src/clean.py -> src/analytics.py -> src/xg_model.py).
Run:  streamlit run dashboard/app.py
"""
from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))
import gold_data as data  # noqa: E402
from pitch import pitch  # noqa: E402

ATTRIBUTION = ("Data: [StatsBomb Open Data](https://github.com/statsbomb/open-data), 2015/16 season. "
               "Processed with Apache Spark (PySpark). Code builds on the MIT-licensed "
               "soccer-spark-analysis project.")
COLORS = {"goal": "#2a9d8f", "miss": "#adb5bd", "home": "#1d4e89", "away": "#e76f51"}

st.set_page_config(page_title="Football Spark Analytics", page_icon="⚽", layout="wide")


@st.cache_data(show_spinner=False)
def load(name: str) -> pd.DataFrame:
    return data.read_gold(name)


@st.cache_data(show_spinner=False)
def load_models() -> dict:
    return data.model_reports()


@st.cache_data(show_spinner=False)
def load_quality() -> dict:
    return data.quality_reports()


def footer() -> None:
    st.divider()
    st.caption(ATTRIBUTION)


# ---------------------------------------------------------------- guard
if not data.available():
    st.title("Football Spark Analytics")
    st.error(f"No gold tables found in `{data.gold_path('')}`. Run the Spark pipeline first "
             "(see README: download → bronze → clean → analytics → xg_model).")
    footer()
    st.stop()

league_table = load("league_table")
leagues_all = sorted(league_table["league"].unique())

# ---------------------------------------------------------------- sidebar
st.sidebar.title("⚽ Football Spark Analytics")
page = st.sidebar.radio("Page", ["Overview", "Leagues & teams", "Players", "Matches", "xG model",
                                 "Data quality", "Findings"])
leagues = st.sidebar.multiselect("League(s)", leagues_all, default=leagues_all)
if not leagues:
    st.sidebar.warning("Select at least one league.")
    st.stop()
st.sidebar.caption("All figures come from Spark-built gold tables (Parquet).")


def lt(name: str) -> pd.DataFrame:
    return data.filter_leagues(load(name), leagues)


# ---------------------------------------------------------------- pages
if page == "Overview":
    st.title("Football Spark Analytics: European football 2015/16")
    st.markdown(
        "This dashboard explores StatsBomb event data (every pass, shot, pressure and carry) for the "
        "2015/16 season. Raw JSON is ingested and cleaned with **Apache Spark**, aggregated with Spark SQL "
        "and window functions into gold tables, and a Spark MLlib **expected goals (xG)** model is trained "
        "on shot freeze frames. Use the sidebar to switch pages and filter leagues.")
    comp = lt("league_comparison")
    c = st.columns(5)
    c[0].metric("Matches", f"{int(comp.matches.sum()):,}")
    c[1].metric("Goals", f"{int(comp.goals.sum()):,}")
    c[2].metric("Goals per match", f"{(comp.goals.sum() / comp.matches.sum()):.2f}")
    c[3].metric("Shot conversion", f"{(comp.shot_conversion_pct * comp.matches).sum() / comp.matches.sum():.1f}%")
    c[4].metric("Pass completion", f"{(comp.pass_completion_pct * comp.matches).sum() / comp.matches.sum():.1f}%")

    st.subheader("League comparison")
    show = comp.drop(columns=["competition_id"]).set_index("league").T
    st.dataframe(show, width="stretch")

    l, r = st.columns(2)
    gt = lt("goal_timing").sort_values("interval_start")
    l.plotly_chart(px.bar(gt, x="interval", y="goals", color="league", barmode="group",
                          title="When are goals scored? (15-minute intervals, incl. stoppage time)"),
                   width="stretch")
    ha = lt("home_away")
    ha_long = ha.melt(id_vars="league", value_vars=["home_win_pct", "draw_pct", "away_win_pct"],
                      var_name="result", value_name="pct")
    r.plotly_chart(px.bar(ha_long, x="league", y="pct", color="result", title="Home advantage: result share (%)",
                          color_discrete_sequence=[COLORS["home"], "#adb5bd", COLORS["away"]]),
                   width="stretch")
    footer()

elif page == "Leagues & teams":
    st.title("Leagues & teams")
    league = st.selectbox("League", leagues)
    tbl = league_table[league_table.league == league].sort_values("position")
    season = load("team_season")
    season = season[season.league == league]
    st.subheader("Final table")
    st.dataframe(tbl.drop(columns=["competition_id", "league"]).set_index("position"),
                 width="stretch", height=420)

    l, r = st.columns(2)
    fig = px.scatter(season, x="xg", y="goals_for", text="team", size="points",
                     title="Goals scored vs expected goals (StatsBomb xG)",
                     labels={"xg": "xG for", "goals_for": "Goals for"})
    m = max(season.xg.max(), season.goals_for.max())
    fig.add_trace(go.Scatter(x=[0, m], y=[0, m], mode="lines", line=dict(dash="dot", color="grey"),
                             name="goals = xG"))
    fig.update_traces(textposition="top center", selector=dict(mode="markers+text"))
    l.plotly_chart(fig, width="stretch")
    r.plotly_chart(px.scatter(season, x="avg_possession_pct", y="points", text="team",
                              title="Possession vs points", trendline=None,
                              labels={"avg_possession_pct": "Average possession %"}).update_traces(
        textposition="top center"), width="stretch")

    st.subheader("Season progression")
    form = load("team_form")
    form = form[form.league == league]
    teams = st.multiselect("Teams", sorted(form.team.unique()), default=list(tbl.team.head(4)))
    metric = st.radio("Metric", ["cum_points", "position_after", "form_points_last5", "form_xg_diff_last5"],
                      horizontal=True)
    sel = form[form.team.isin(teams)].sort_values("match_no")
    fig = px.line(sel, x="match_no", y=metric, color="team", markers=True,
                  labels={"match_no": "Match number"})
    if metric == "position_after":
        fig.update_yaxes(autorange="reversed")
    st.plotly_chart(fig, width="stretch")

    st.subheader("Pass network")
    team = st.selectbox("Team", sorted(season.team))
    pn = load("pass_network")
    pn = pn[(pn.league == league) & (pn.team == team)]
    min_p = st.slider("Minimum passes between a pair", 15, int(max(15, pn.passes.max() if len(pn) else 15)), 30)
    pn = pn[pn.passes >= min_p]
    fig = pitch(height=520)
    for row in pn.itertuples():
        fig.add_trace(go.Scatter(x=[row.x, row.recipient_x], y=[row.y, row.recipient_y], mode="lines",
                                 line=dict(width=1 + row.passes / max(pn.passes.max(), 1) * 8, color="#1d4e89"),
                                 opacity=0.5, hoverinfo="text", showlegend=False,
                                 text=f"{row.player} → {row.recipient}: {row.passes} passes"))
    nodes = pn.groupby("player").agg(x=("x", "mean"), y=("y", "mean"), passes=("passes", "sum")).reset_index()
    fig.add_trace(go.Scatter(x=nodes.x, y=nodes.y, mode="markers+text", text=nodes.player.str.split().str[-1],
                             textposition="top center", marker=dict(size=10 + nodes.passes / max(nodes.passes.max(), 1) * 20,
                                                                    color="#e76f51"), name="Average pass origin"))
    st.plotly_chart(fig, width="stretch")
    st.caption("Season-level network: lines join passer and receiver; positions are average pass locations.")
    footer()

elif page == "Players":
    st.title("Players")
    ps = lt("player_season")
    c = st.columns(3)
    min_minutes = c[0].slider("Minimum minutes played", 0, 3420, 900, step=90)
    team_opt = ["All"] + sorted(ps.team.unique())
    team = c[1].selectbox("Team", team_opt)
    pos = c[2].selectbox("Position (most played)", ["All"] + sorted(ps.position.dropna().unique()))
    f = ps[ps.minutes >= min_minutes]
    if team != "All":
        f = f[f.team == team]
    if pos != "All":
        f = f[f.position == pos]
    st.caption(f"{len(f)} players match the filters.")
    metric = st.selectbox("Rank by", ["goals", "npxg", "npg_minus_npxg", "assists", "key_passes", "goals_p90",
                                      "npxg_p90", "key_passes_p90", "progressive_passes_p90", "pressures_p90",
                                      "interceptions_p90", "dribbles_p90", "pass_completion_pct"])
    top = f.sort_values(metric, ascending=False).head(15)
    fig = px.bar(top, x=metric, y="player", color="team", orientation="h", title=f"Top 15 by {metric}",
                 color_discrete_sequence=px.colors.qualitative.Dark24)
    fig.update_yaxes(categoryorder="array", categoryarray=list(top["player"][::-1]))
    st.plotly_chart(fig, width="stretch")
    st.plotly_chart(px.scatter(f, x="npxg", y="non_penalty_goals", hover_name="player", color="league",
                               title="Non-penalty goals vs non-penalty xG"), width="stretch")
    st.dataframe(f.drop(columns=["competition_id", "player_id"]).sort_values(metric, ascending=False),
                 width="stretch", height=360)

    st.subheader("Player roles (Spark MLlib KMeans)")
    roles_rep = data.role_reports()
    if roles_rep:
        rtag = st.selectbox("Clustering run", sorted(roles_rep, key=len, reverse=True), key="roles_tag")
        rr = roles_rep[rtag]
        roles = data.filter_leagues(data.player_roles(rtag), leagues)
        st.markdown(f"{rr['players']} outfield players with {rr['min_minutes']:.0f}+ minutes, clustered on "
                    f"{len(rr['features'])} per-90 features. k = **{rr['best_k']}** was chosen by silhouette "
                    f"({rr['silhouette_by_k'][str(rr['best_k'])]:.3f}). Labels list each cluster's most "
                    "above-average features.")
        rc = st.columns(2)
        xf = rc[0].selectbox("x axis", rr["features"], index=rr["features"].index("npxg_p90"))
        yf = rc[1].selectbox("y axis", rr["features"], index=rr["features"].index("pressures_p90"))
        st.plotly_chart(px.scatter(roles, x=xf, y=yf, color="role", hover_name="player",
                                   hover_data=["team", "position", "minutes"]), width="stretch")
        st.dataframe(pd.DataFrame([{"role": c["label"], "players": c["players"], "examples": ", ".join(c["examples"])}
                                   for c in rr["clusters"]]), width="stretch", hide_index=True)
    else:
        st.info("Run `python src/player_roles.py` to add KMeans player roles.")

    st.subheader("Player shot map")
    player = st.selectbox("Player", sorted(f.player.unique()) if len(f) else [])
    if player:
        sm = load("shots_map")
        sm = sm[(sm.player == player) & sm.league.isin(leagues)]
        fig = pitch(half=True)
        for goal, g in sm.groupby("is_goal"):
            fig.add_trace(go.Scatter(x=g.x, y=g.y, mode="markers", name="Goal" if goal else "No goal",
                                     marker=dict(size=6 + g.statsbomb_xg * 30, color=COLORS["goal" if goal else "miss"],
                                                 line=dict(width=1, color="white")),
                                     text=g.apply(lambda r: f"{r.home_team} v {r.away_team}, {r.minute}' "
                                                  f"xG {r.statsbomb_xg:.2f} ({r.outcome})", axis=1),
                                     hoverinfo="text"))
        st.plotly_chart(fig, width="stretch")
        st.caption(f"{len(sm)} shots, {int(sm.is_goal.sum())} goals, {sm.statsbomb_xg.sum():.1f} xG. "
                   "Marker size = StatsBomb xG.")
    footer()

elif page == "Matches":
    st.title("Match explorer")
    tms = lt("team_match_stats")
    home = tms[tms.venue == "home"].copy()
    home["label"] = (home.match_date.astype(str) + "  " + home.team + " " + home.goals_for.astype(str) + "-"
                     + home.goals_against.astype(str) + " " + home.opponent)
    c = st.columns(2)
    team = c[0].selectbox("Team", ["All"] + sorted(tms.team.unique()))
    if team != "All":
        home = home[(home.team == team) | (home.opponent == team)]
    choice = c[1].selectbox("Match", home.sort_values("match_date").label)
    mrow = home[home.label == choice].iloc[0]
    both = tms[tms.match_id == mrow.match_id].set_index("venue")
    k = st.columns(4)
    for i, (lbl, col, fmt) in enumerate([("Goals", "goals_for", "{:.0f}"), ("xG", "xg", "{:.2f}"),
                                         ("Shots (on target)", None, None), ("Possession", "possession_pct", "{:.0f}%")]):
        if col is None:
            v = f"{both.loc['home','shots']} ({both.loc['home','shots_on_target']}) – {both.loc['away','shots']} ({both.loc['away','shots_on_target']})"
        else:
            v = f"{fmt.format(both.loc['home', col])} – {fmt.format(both.loc['away', col])}"
        k[i].metric(lbl, v)

    sm = load("shots_map")
    sm = sm[sm.match_id == mrow.match_id].sort_values(["period", "minute", "second"])
    l, r = st.columns(2)
    fig = pitch(height=420)
    for t, g in sm.groupby("team"):
        is_home = t == mrow.team
        x = g.x if is_home else 120 - g.x
        y = g.y if is_home else 80 - g.y
        fig.add_trace(go.Scatter(x=x, y=y, mode="markers", name=t,
                                 marker=dict(size=6 + g.statsbomb_xg * 30, color=COLORS["home" if is_home else "away"],
                                             symbol=["star" if bool(v) else "circle" for v in g.is_goal],
                                             line=dict(width=1, color="white")),
                                 text=g.apply(lambda r: f"{r.player} {r.minute}' xG {r.statsbomb_xg:.2f} ({r.outcome})",
                                              axis=1), hoverinfo="text"))
    fig.update_layout(title="Shot map (home attacks right, stars = goals)")
    l.plotly_chart(fig, width="stretch")

    sm["t"] = sm.minute + sm.second / 60
    fig = go.Figure()
    for t, g in sm.groupby("team"):
        g = g.sort_values("t")
        xs = [0] + list(g.t) + [max(95, sm.t.max() + 1)]
        ys = [0] + list(g.statsbomb_xg.cumsum()) + [g.statsbomb_xg.sum()]
        fig.add_trace(go.Scatter(x=xs, y=ys, line_shape="hv", name=t,
                                 line=dict(color=COLORS["home" if t == mrow.team else "away"])))
        is_goal = g.is_goal.astype(bool)
        goals = g[is_goal]
        fig.add_trace(go.Scatter(x=goals.t, y=g.statsbomb_xg.cumsum()[is_goal], mode="markers",
                                 marker=dict(symbol="star", size=14, color=COLORS["home" if t == mrow.team else "away"]),
                                 text=goals.player, hoverinfo="text", showlegend=False))
    fig.update_layout(title="Cumulative xG timeline", xaxis_title="Minute", yaxis_title="xG", height=420)
    r.plotly_chart(fig, width="stretch")
    st.dataframe(sm[["period", "minute", "team", "player", "shot_type", "body_part", "outcome", "statsbomb_xg",
                     "distance"]], width="stretch", hide_index=True)
    footer()

elif page == "xG model":
    st.title("Expected goals model (Spark MLlib)")
    models = load_models()
    if not models:
        st.warning("No model report found. Run `python src/xg_model.py`.")
        footer()
        st.stop()
    tag = st.selectbox("Model run", sorted(models, key=len, reverse=True))
    rep = models[tag]
    d = rep["data"]
    st.markdown(
        f"Trained on **{d['train_shots']:,}** non-penalty shots from {d['train_matches']} matches and tested on "
        f"**{d['test_shots']:,}** shots from {d['test_matches']} *different* matches (matches in both sets: "
        f"{d['matches_in_both']}). Hyper-parameters were tuned with 3-fold cross-validation where folds are also "
        f"split by match. Best model by test log loss: **{rep['best_model']}**. StatsBomb's own xG is shown only as "
        "an external benchmark and is never used as a feature.")
    mt = pd.DataFrame(rep["metrics_test"]).T.reset_index().rename(columns={"index": "model"})
    cols = [c for c in ["model", "roc_auc", "pr_auc", "log_loss", "brier", "mean_pred", "goal_rate", "cv_auc_mean"]
            if c in mt.columns]
    st.dataframe(mt[cols].style.format({c: "{:.3f}" for c in cols if c != "model"}, na_rep="–"),
                 width="stretch", hide_index=True)
    l, r = st.columns(2)
    cal = data.calibration(tag)
    if not cal.empty:
        fig = px.line(cal, x="mean_predicted", y="observed_rate", color="source", markers=True,
                      title="Calibration on the test set (10 bins)")
        fig.add_trace(go.Scatter(x=[0, 1], y=[0, 1], mode="lines", line=dict(dash="dot", color="grey"),
                                 name="perfect"))
        l.plotly_chart(fig, width="stretch")
    fi = pd.DataFrame(rep.get("feature_importance", [])).head(12)
    if not fi.empty:
        fi["feature"] = fi.feature.str.replace("_imp$", "", regex=True)
        r.plotly_chart(px.bar(fi[::-1], x="importance", y="feature", orientation="h",
                              title=f"Feature importance ({rep['best_model']})"), width="stretch")
    pred = data.gold_path(f"xg_test_predictions_{tag}")
    if pred.exists():
        p = pd.read_parquet(pred)
        st.plotly_chart(px.scatter(p, x="statsbomb_xg", y="xg_pred", color=p.label.map({1: "goal", 0: "no goal"}),
                                   opacity=0.5, title="Our xG vs StatsBomb xG on test shots",
                                   labels={"xg_pred": "Our model", "statsbomb_xg": "StatsBomb"}),
                        width="stretch")
    with st.expander("Features and exclusions"):
        st.json({"features": rep["features"], "excluded": rep["excluded"]})
    footer()

elif page == "Data quality":
    st.title("Data quality (silver layer)")
    st.markdown("Checks and cleaning rules applied by `src/clean.py`; counts come from the run's quality report.")
    for tag, rows in load_quality().items():
        st.subheader(tag)
        st.dataframe(pd.DataFrame(rows), width="stretch", hide_index=True)
    footer()

else:
    st.title("Key findings")
    st.markdown("These sentences are generated from the gold tables at run time.")
    for s in data.key_findings(lt("league_table"), lt("team_season"), lt("player_season"), lt("home_away")):
        st.markdown(f"- {s}")
    models = load_models()
    for tag, rep in models.items():
        best = rep["best_model"]
        m = rep["metrics_test"]
        st.markdown(f"- xG model ({tag}): {best} reached test ROC-AUC {m[best]['roc_auc']:.3f} and log loss "
                    f"{m[best]['log_loss']:.3f}, against {m['baseline_constant_rate']['log_loss']:.3f} for a constant "
                    f"baseline and {m['statsbomb_xg_benchmark']['log_loss']:.3f} for StatsBomb's commercial model.")
    footer()
