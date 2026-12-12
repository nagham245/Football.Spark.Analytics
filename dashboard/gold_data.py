"""Data access for the dashboard: reads ONLY the small gold tables and generated
reports written by the Spark pipeline. No raw data is processed here."""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import config  # noqa: E402

GOLD_TABLES = ["league_table", "team_match_stats", "team_form", "team_season", "home_away",
               "league_comparison", "player_season", "goal_timing", "shot_zones", "shots_map", "pass_network"]


def gold_path(name: str, gold: Path | None = None) -> Path:
    return Path(gold or config.GOLD) / name


def available(gold: Path | None = None) -> list[str]:
    return [t for t in GOLD_TABLES if gold_path(t, gold).exists()]


def read_gold(name: str, gold: Path | None = None) -> pd.DataFrame:
    """Read a gold table (a partitioned Parquet folder). Partition column competition_id
    is restored as an integer."""
    path = gold_path(name, gold)
    if not path.exists():
        return pd.DataFrame()
    df = pd.read_parquet(path)
    if "competition_id" in df.columns:
        df["competition_id"] = df["competition_id"].astype(int)
    return df


def model_reports(reports: Path | None = None) -> dict[str, dict]:
    d = Path(reports or config.REPORTS) / "model"
    return {p.stem.replace("xg_metrics_", ""): json.loads(p.read_text(encoding="utf-8"))
            for p in sorted(d.glob("xg_metrics_*.json"))} if d.exists() else {}


def calibration(tag: str, gold: Path | None = None) -> pd.DataFrame:
    p = gold_path(f"xg_calibration_{tag}", gold)
    return pd.read_parquet(p) if p.exists() else pd.DataFrame()


def quality_reports(reports: Path | None = None) -> dict[str, list[dict]]:
    d = Path(reports or config.REPORTS)
    return {p.stem.replace("data_quality_", ""): json.loads(p.read_text(encoding="utf-8"))
            for p in sorted(d.glob("data_quality_*.json"))} if d.exists() else {}


def filter_leagues(df: pd.DataFrame, leagues: list[str]) -> pd.DataFrame:
    return df[df["league"].isin(leagues)] if not df.empty and "league" in df.columns else df


def key_findings(league_table: pd.DataFrame, team_season: pd.DataFrame, players: pd.DataFrame,
                 home_away: pd.DataFrame) -> list[str]:
    """Findings computed from the data at run time; nothing hard-coded."""
    out = []
    for league, ha in home_away.groupby("league"):
        r = ha.iloc[0]
        out.append(f"{league}: home teams scored {r.home_goals_per_match:.2f} goals per match vs "
                   f"{r.away_goals_per_match:.2f} away, and won {r.home_win_pct:.1f}% of matches "
                   f"(away wins {r.away_win_pct:.1f}%).")
    for league, t in team_season.groupby("league"):
        champ = t.sort_values("position").iloc[0]
        top_xg = t.sort_values("xg_diff", ascending=False).iloc[0]
        out.append(f"{league}: champions {champ.team} ({int(champ.points)} pts) had an xG difference of "
                   f"{champ.xg_diff:+.1f}; the best xG difference belonged to {top_xg.team} ({top_xg.xg_diff:+.1f}).")
    if not players.empty:
        p = players[players["minutes"] >= 900]
        for league, g in p.groupby("league"):
            over = g.sort_values("npg_minus_npxg", ascending=False).iloc[0]
            top = g.sort_values("goals", ascending=False).iloc[0]
            out.append(f"{league}: top scorer {top.player} ({int(top.goals)} goals); biggest finishing "
                       f"over-performance vs xG: {over.player} ({over.npg_minus_npxg:+.1f} non-penalty goals).")
    return out


def role_reports(reports: Path | None = None) -> dict[str, dict]:
    d = Path(reports or config.REPORTS) / "model"
    return {p.stem.replace("player_roles_", ""): json.loads(p.read_text(encoding="utf-8"))
            for p in sorted(d.glob("player_roles_*.json"))} if d.exists() else {}


def player_roles(tag: str, gold: Path | None = None) -> pd.DataFrame:
    p = gold_path(f"player_roles_{tag}", gold)
    return pd.read_parquet(p) if p.exists() else pd.DataFrame()


# ---------------------------------------------------------------- additions for the redesigned dashboard
def missing_reports(reports: Path | None = None) -> dict[str, list[dict]]:
    """Per-column null counts per league written by src/clean.py (missing_values_<tag>.json)."""
    d = Path(reports or config.REPORTS)
    return {p.stem.replace("missing_values_", ""): json.loads(p.read_text(encoding="utf-8"))
            for p in sorted(d.glob("missing_values_*.json"))} if d.exists() else {}


def quality_frame(rows: list[dict]) -> pd.DataFrame:
    """Quality report rows -> one row per check, one column per league (+ total).
    Older reports without a per-league breakdown give only the total column."""
    recs = []
    for r in rows:
        rec = {"check": r["check"], "description": r["description"], "action": r.get("action") or ""}
        rec.update(r.get("by_league") or {})
        rec["total"] = r["rows"]
        recs.append(rec)
    return pd.DataFrame(recs)


def position_group(position: str | None) -> str:
    """StatsBomb position name -> broad group used for like-for-like percentiles."""
    p = (position or "").lower()
    if "goalkeeper" in p:
        return "Goalkeeper"
    if "back" in p:
        return "Defender"
    if "midfield" in p:
        return "Midfielder"
    if "wing" in p or "forward" in p:
        return "Forward"
    return "Other"


def tag_for(leagues: list[str], tags) -> str | None:
    """Pick the report tag that covers the selected leagues (longest tag first)."""
    codes = {lg.name: lg.code for lg in config.LEAGUES.values()}
    want = {codes.get(lg) for lg in leagues}
    ordered = sorted(tags, key=len, reverse=True)
    for t in ordered:
        if want <= set(t.split("_")):
            return t
    return ordered[0] if ordered else None


def _corr(a: pd.Series, b: pd.Series) -> float:
    return float(a.corr(b)) if len(a) > 2 else float("nan")


def insights(team_season: pd.DataFrame, home_away: pd.DataFrame, goal_timing: pd.DataFrame,
             shot_zones: pd.DataFrame, players: pd.DataFrame, comparison: pd.DataFrame) -> list[dict]:
    """Findings computed from the gold tables at run time (nothing hard-coded).
    Each item: {kicker, title, body, source}. Empty inputs simply give fewer findings."""
    out: list[dict] = []
    if not home_away.empty:
        ha = home_away.sort_values("home_win_pct")
        lo, hi = ha.iloc[0], ha.iloc[-1]
        xg_part = ""
        if "home_xg_per_match" in ha.columns:
            more = int((ha.home_xg_per_match > ha.away_xg_per_match).sum())
            xg_part = (f" Home sides also created more xG per match in {more} of {len(ha)} leagues, so the "
                       "advantage shows up in chance quality, not only in results.")
        out.append(dict(kicker="Home advantage", title=f"Home teams win {lo.home_win_pct:.0f}–{hi.home_win_pct:.0f}% of matches",
                        body=f"Lowest in {lo.league} ({lo.home_win_pct:.1f}% home wins vs {lo.away_win_pct:.1f}% away), "
                             f"highest in {hi.league} ({hi.home_win_pct:.1f}% vs {hi.away_win_pct:.1f}%).{xg_part}",
                        source="gold/home_away"))
    if len(team_season) > 2:
        r_xgd = _corr(team_season.points, team_season.xg_diff)
        r_pos = _corr(team_season.points, team_season.avg_possession_pct)
        out.append(dict(kicker="What wins points", title=f"Points follow xG difference (r = {r_xgd:.2f}) more than possession (r = {r_pos:.2f})",
                        body=f"Across {len(team_season)} team-seasons, the balance of chances created and conceded explains "
                             "the table far better than how much of the ball a team has.",
                        source="gold/team_season"))
        champs, best_n = [], 0
        order = {n: i for i, n in enumerate(["Premier League", "La Liga", "Serie A", "Ligue 1"])}
        for lg, t in sorted(team_season.groupby("league"), key=lambda kv: order.get(kv[0], 9)):
            c = t.sort_values("position").iloc[0]
            rank = int(t.xg_diff.rank(ascending=False, method="min")[c.name])
            champs.append(f"{lg}: {c.team} (xG-difference rank {rank})")
            best_n += int(rank == 1)
        n_lg = team_season.league.nunique()
        out.append(dict(kicker="Champions", title=f"{best_n} of {n_lg} champions also had the best xG difference",
                        body="; ".join(champs) + ". A rank above 1 means another team had a better xG difference.",
                        source="gold/team_season"))
        t = team_season.assign(gap=team_season.goals_for - team_season.xg)
        over, under = t.sort_values("gap").iloc[-1], t.sort_values("gap").iloc[0]
        out.append(dict(kicker="Finishing", title=f"{over.team} outscored their xG by {over.gap:+.1f} goals",
                        body=f"The largest over-performance among the {len(t)} teams ({over.league}). The largest "
                             f"under-performance was {under.team} ({under.league}, {under.gap:+.1f}).",
                        source="gold/team_season (goals_for − StatsBomb xG)"))
    if not goal_timing.empty:
        g = goal_timing.copy()
        g["share"] = 100 * g.goals / g.groupby("league").goals.transform("sum")
        last = g[g.interval_start == g.interval_start.max()]
        peak = g.loc[g.groupby("league").share.idxmax()]
        n_last = int((peak.interval_start == g.interval_start.max()).sum())
        title = (f"The final interval (75–90+) has the most goals in {n_last} of {g.league.nunique()} leagues"
                 if n_last else "The final interval is not the peak in any selected league")
        out.append(dict(kicker="Goal timing", title=title,
                        body="Share of each league's goals scored from minute 75 (incl. stoppage time): "
                             + ", ".join(f"{r.league} {r.share:.1f}%" for r in last.sort_values("league").itertuples())
                             + ". An even spread would be 16.7% per interval.",
                        source="gold/goal_timing"))
    if not shot_zones.empty:
        z = shot_zones.groupby("distance_band", as_index=False)[["shots", "goals"]].sum()
        z["conv"] = 100 * z.goals / z.shots
        z["o"] = z.distance_band.str.extract(r"(\d+)").astype(float)
        z = z.sort_values("o")
        a, b = z.iloc[0], z.iloc[-1]
        out.append(dict(kicker="Shot quality", title=f"Conversion falls from {a.conv:.0f}% ({a.distance_band}) to {b.conv:.1f}% ({b.distance_band})",
                        body=f"{int(z.shots.sum()):,} non-penalty shots across the selected leagues, grouped by "
                             "distance from the goal centre.",
                        source="gold/shot_zones"))
    if not players.empty and "npg_minus_npxg" in players.columns:
        p = players[players.minutes >= 900]
        if len(p):
            top = p.sort_values("npg_minus_npxg").iloc[-1]
            out.append(dict(kicker="Players", title=f"{top.player}: {top.npg_minus_npxg:+.1f} non-penalty goals above xG",
                            body=f"The biggest finishing over-performance among {len(p):,} players with 900+ minutes "
                                 f"({top.team}, {top.league}: {int(top.non_penalty_goals)} non-penalty goals from "
                                 f"{top.npxg:.1f} npxG).",
                            source="gold/player_season"))
    if len(comparison) > 1:
        c = comparison
        gm, pc = c.sort_values("goals_per_match").iloc[-1], c.sort_values("pass_completion_pct").iloc[-1]
        out.append(dict(kicker="League styles", title=f"{gm.league} had the most goals per match ({gm.goals_per_match:.2f})",
                        body=f"{pc.league} had the highest pass completion ({pc.pass_completion_pct:.1f}%). "
                             "Goals per match by league: " + ", ".join(f"{r.league} {r.goals_per_match:.2f}"
                                                                      for r in c.sort_values('league').itertuples()) + ".",
                        source="gold/league_comparison"))
    return out
