"""Tests for the dashboard data layer (reads gold Parquet; no Spark needed)."""
import json
import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dashboard"))
import gold_data  # noqa: E402


@pytest.fixture()
def gold(tmp_path):
    g = tmp_path / "gold"
    lt = pd.DataFrame({"league": ["Premier League", "Premier League"], "team": ["A", "B"], "points": [10, 5],
                       "position": [1, 2]})
    (g / "league_table" / "competition_id=2").mkdir(parents=True)
    lt.to_parquet(g / "league_table" / "competition_id=2" / "part-0.parquet")
    return g


def test_read_gold_restores_partition_column(gold):
    df = gold_data.read_gold("league_table", gold)
    assert len(df) == 2
    assert df["competition_id"].tolist() == [2, 2]
    assert gold_data.available(gold) == ["league_table"]


def test_missing_table_returns_empty(gold):
    assert gold_data.read_gold("player_season", gold).empty


def test_filter_leagues():
    df = pd.DataFrame({"league": ["Premier League", "La Liga"], "x": [1, 2]})
    assert gold_data.filter_leagues(df, ["La Liga"])["x"].tolist() == [2]


def test_model_reports(tmp_path):
    (tmp_path / "model").mkdir()
    (tmp_path / "model" / "xg_metrics_PL.json").write_text(json.dumps({"best_model": "gbt"}), encoding="utf-8")
    assert gold_data.model_reports(tmp_path) == {"PL": {"best_model": "gbt"}}


def test_key_findings_are_data_driven():
    lt = pd.DataFrame()
    ts = pd.DataFrame({"league": ["L", "L"], "team": ["A", "B"], "position": [2, 1], "points": [50, 60],
                       "xg_diff": [10.0, 5.0]})
    ps = pd.DataFrame({"league": ["L", "L"], "player": ["P", "Q"], "minutes": [1000, 2000], "goals": [3, 9],
                       "npg_minus_npxg": [2.5, -1.0]})
    ha = pd.DataFrame({"league": ["L"], "home_goals_per_match": [1.5], "away_goals_per_match": [1.1],
                       "home_win_pct": [45.0], "away_win_pct": [30.0]})
    out = gold_data.key_findings(lt, ts, ps, ha)
    text = " ".join(out)
    assert "champions B (60 pts)" in text and "best xG difference belonged to A" in text
    assert "top scorer Q (9 goals)" in text and "P (+2.5" in text


PAGES = ["Overview", "Leagues & teams", "Players", "Matches", "xG model", "Data quality", "Findings"]


@pytest.mark.skipif(not gold_data.available(), reason="gold tables not built yet; run the pipeline first")
@pytest.mark.parametrize("page", PAGES)
def test_every_page_renders_without_errors(page):
    from streamlit.testing.v1 import AppTest
    app = Path(__file__).resolve().parents[1] / "dashboard" / "app.py"
    at = AppTest.from_file(str(app), default_timeout=180)
    at.run()
    at.sidebar.radio[0].set_value(page).run()
    assert not at.exception, [e.value for e in at.exception]
