"""Offline checks for scripts/fetch_crests.py (no network)."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "dashboard"))

import clubs  # noqa: E402
import fetch_crests as fc  # noqa: E402


def _claim(value, rank="normal", qualifiers=None):
    return {"rank": rank, "mainsnak": {"datavalue": {"value": value}}, "qualifiers": qualifiers or {}}


def test_every_club_has_an_article_and_league():
    assert set(fc.CLUB_ARTICLES) == set(clubs.CLUBS)
    for league, _ in fc.CLUB_ARTICLES.values():
        assert league in fc.COUNTRIES


def test_pick_logo_prefers_current_and_preferred():
    t = lambda y: [{"datavalue": {"value": {"time": f"+{y}-01-01T00:00:00Z"}}}]  # noqa: E731
    claims = {"P154": [
        _claim("old.svg", qualifiers={"P580": t(1990), "P582": t(2010)}),
        _claim("new.svg", qualifiers={"P580": t(2010)}),
        _claim("bad.svg", rank="deprecated"),
    ]}
    assert fc.pick_logo(claims) == "new.svg"
    claims["P154"].append(_claim("pref.svg", rank="preferred"))
    assert fc.pick_logo(claims) == "pref.svg"
    assert fc.pick_logo({}) is None


def test_football_club_check():
    club = {"P31": [_claim({"id": fc.FOOTBALL_CLUB})]}
    city = {"P31": [_claim({"id": "Q515"})]}
    assert fc.is_football_club(club)
    assert not fc.is_football_club(city)
