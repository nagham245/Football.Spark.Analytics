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
