"""Render tests for the redesigned dashboard (need the gold tables; skipped otherwise)."""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dashboard"))
import gold_data  # noqa: E402

APP = str(Path(__file__).resolve().parents[1] / "dashboard" / "app.py")
needs_gold = pytest.mark.skipif(not gold_data.available(), reason="gold tables not built yet; run the pipeline first")


def _app(page):
    from streamlit.testing.v1 import AppTest
    at = AppTest.from_file(APP, default_timeout=180)
    at.run()
    at.sidebar.radio[0].set_value(page).run()
    return at


def _ok(at):
    assert not at.exception, [e.value for e in at.exception]


@needs_gold
@pytest.mark.parametrize("page", ["Leagues & Teams", "Match Center"])
@pytest.mark.parametrize("league", ["Premier League", "La Liga", "Serie A", "Ligue 1"])
def test_single_league_pages_for_every_league(page, league):
    at = _app(page)
    at.radio(key="lt_league" if page == "Leagues & Teams" else "mc_league").set_value(league).run()
    _ok(at)


@needs_gold
@pytest.mark.parametrize("page", ["Overview", "Scouting Center", "Findings", "Data Quality"])
@pytest.mark.parametrize("league", ["Premier League", "La Liga", "Serie A", "Ligue 1"])
def test_multi_league_pages_filtered_to_one_league(page, league):
    at = _app(page)
    at.sidebar.multiselect[0].set_value([league]).run()
    _ok(at)


@needs_gold
def test_empty_states_do_not_crash():
    at = _app("Scouting Center")
    at.text_input(key="pl_search").input("no such player zzz").run()
    _ok(at)
    assert any("No player matches" in i.value for i in at.info)
    at = _app("Overview")
    at.sidebar.multiselect[0].set_value([]).run()
    _ok(at)


@needs_gold
def test_player_comparison_and_role_axes():
    at = _app("Scouting Center")
    opts = at.selectbox(key="sc_p2").options
    at.selectbox(key="sc_p2").set_value(opts[2]).run()
    at.selectbox(key="rx").set_value("dribbles_p90").run()
    _ok(at)


@needs_gold
def test_xg_and_quality_report_selectors():
    for page, key in [("xG Analytics", "xg_tag"), ("Data Quality", "dq_tag")]:
        at = _app(page)
        for opt in at.radio(key=key).options:
            at.radio(key=key).set_value(opt).run()
            _ok(at)
