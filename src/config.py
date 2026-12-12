"""Project-wide settings: which StatsBomb seasons we use and where data lives.

All paths are relative to the repository root, so the same code runs on
Windows (D:\\Football.Spark.Analytics) and Linux/CI without changes.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = Path(os.environ.get("FSA_DATA_DIR", ROOT / "data"))
RAW = DATA / "raw"                      # StatsBomb JSON exactly as downloaded (never modified)
PROCESSED = DATA / "processed"
BRONZE = PROCESSED / "bronze"           # lossless Parquet copy of raw JSON
SILVER = PROCESSED / "silver"           # cleaned, analysis-ready tables
GOLD = PROCESSED / "gold"               # small summary tables for EDA and the dashboard
REPORTS = Path(os.environ.get("FSA_REPORTS_DIR", ROOT / "reports"))
SCHEMAS = Path(__file__).resolve().parent / "schemas"


@dataclass(frozen=True)
class League:
    competition_id: int
    season_id: int
    name: str
    code: str


# The four complete 2015/16 men's leagues in StatsBomb Open Data
# (Bundesliga 2015/16 has only 34 matches and is excluded; Ligue 1 has 377/380).
LEAGUES = {
    "PL": League(2, 27, "Premier League", "PL"),
    "LL": League(11, 27, "La Liga", "LL"),
    "SA": League(12, 27, "Serie A", "SA"),
    "L1": League(7, 27, "Ligue 1", "L1"),
}
DEFAULT_LEAGUES = ["PL"]   # Premier League first; extend with --leagues PL LL SA L1

# StatsBomb pitch: 120 x 80 yards, goal centre at (120, 40), posts at y = 36 and 44.
PITCH_X, PITCH_Y = 120.0, 80.0
GOAL_X, GOAL_Y = 120.0, 40.0
POST_LEFT_Y, POST_RIGHT_Y = 36.0, 44.0


def resolve_leagues(codes: list[str] | None) -> list[League]:
    codes = codes or DEFAULT_LEAGUES
    unknown = [c for c in codes if c.upper() not in LEAGUES]
    if unknown:
        raise ValueError(f"Unknown league code(s) {unknown}; choose from {sorted(LEAGUES)}")
    return [LEAGUES[c.upper()] for c in codes]
