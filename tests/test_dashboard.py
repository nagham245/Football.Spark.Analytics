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


PAGES = ["Overview", "Leagues & Teams", "Scouting Center", "Match Center", "xG Analytics", "Data Quality",
         "Findings"]


@pytest.mark.skipif(not gold_data.available(), reason="gold tables not built yet; run the pipeline first")
@pytest.mark.parametrize("page", PAGES)
def test_every_page_renders_without_errors(page):
    from streamlit.testing.v1 import AppTest
    app = Path(__file__).resolve().parents[1] / "dashboard" / "app.py"
    at = AppTest.from_file(str(app), default_timeout=180)
    at.run()
    at.sidebar.radio[0].set_value(page).run()
    assert not at.exception, [e.value for e in at.exception]


def test_quality_frame_handles_per_league_and_old_reports():
    new = [{"check": "R9_score_mismatch_matches", "description": "d", "rows": 1, "action": "must be 0",
            "by_league": {"La Liga": 1, "Premier League": 0}}]
    old = [{"check": "R9_score_mismatch_matches", "description": "d", "rows": 0, "action": "must be 0"}]
    f = gold_data.quality_frame(new)
    assert f.loc[0, "La Liga"] == 1 and f.loc[0, "total"] == 1
    assert list(gold_data.quality_frame(old).columns) == ["check", "description", "action", "total"]


def test_position_group_and_tag_for():
    assert gold_data.position_group("Left Center Back") == "Defender"
    assert gold_data.position_group("Right Wing") == "Forward"
    assert gold_data.position_group("Center Defensive Midfield") == "Midfielder"
    assert gold_data.position_group(None) == "Other"
    assert gold_data.tag_for(["Premier League"], ["PL", "PL_LL_SA_L1"]) == "PL_LL_SA_L1"
    assert gold_data.tag_for(["La Liga"], ["PL"]) == "PL"  # falls back to what exists


def test_insights_are_computed_from_inputs():
    ts = pd.DataFrame({"league": ["L"] * 3, "team": ["A", "B", "C"], "position": [1, 2, 3], "points": [80, 60, 30],
                       "xg_diff": [10.0, 20.0, -30.0], "avg_possession_pct": [45.0, 60.0, 50.0],
                       "goals_for": [70, 60, 30], "xg": [60.0, 61.0, 35.0]})
    ha = pd.DataFrame({"league": ["L"], "home_win_pct": [45.0], "away_win_pct": [30.0],
                       "home_xg_per_match": [1.5], "away_xg_per_match": [1.1]})
    gt = pd.DataFrame({"league": ["L", "L"], "interval_start": [0, 75], "goals": [10, 30]})
    out = gold_data.insights(ts, ha, gt, pd.DataFrame(), pd.DataFrame(), pd.DataFrame())
    text = " ".join(f["title"] + " " + f["body"] for f in out)
    assert "A (xG-difference rank 2)" in text and "0 of 1 champions" in text  # B had the better xGD
    assert "A outscored their xG by +10.0" in text
    assert "most goals in 1 of 1 leagues" in text


def test_club_badges_and_flags():
    import clubs
    teams = gold_data.read_gold("league_table").team.unique() if gold_data.available() else list(clubs.CLUBS)
    missing = [t for t in teams if t not in clubs.CLUBS]
    assert not missing, f"teams without a badge entry: {missing}"
    assert len({v[0] for v in clubs.CLUBS.values()}) == len(clubs.CLUBS)  # codes are unique
    assert clubs.slug("Saint-Étienne") == "saint-etienne"
    assert clubs.crest_uri("Leicester City").startswith("data:image/")
    assert clubs.initials_badge("Unknown Town FC").startswith("data:image/svg+xml")
    for lg in ["Premier League", "La Liga", "Serie A", "Ligue 1"]:
        assert clubs.flag_uri(lg)
    assert clubs.flag_img("Bundesliga") == ""
