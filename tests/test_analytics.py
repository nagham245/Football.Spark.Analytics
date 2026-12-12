"""Tests for src/analytics.py gold logic on a tiny 3-team league."""
import datetime as dt

import pytest
from pyspark.sql import functions as F

import analytics


@pytest.fixture(scope="module")
def matches(spark):
    d = dt.date
    rows = [  # A beats B, B draws C, C beats A, A beats C
        (2, "PL", 1, d(2015, 8, 8), 1, "A", "B", 2, 0, "H"),
        (2, "PL", 2, d(2015, 8, 15), 2, "B", "C", 1, 1, "D"),
        (2, "PL", 3, d(2015, 8, 22), 3, "C", "A", 3, 1, "H"),
        (2, "PL", 4, d(2015, 8, 29), 4, "A", "C", 1, 0, "H"),
    ]
    return spark.createDataFrame(rows, "competition_id long, league string, match_id long, match_date date, "
                                       "match_week long, home_team string, away_team string, home_score long, "
                                       "away_score long, result string")


def test_team_match_rows_two_per_match_and_points(matches):
    rows = analytics.team_match_rows(matches)
    assert rows.count() == 8
    r = {(x.match_id, x.team): x for x in rows.collect()}
    assert r[(1, "A")].points == 3 and r[(1, "B")].points == 0 and r[(2, "C")].points == 1
    assert r[(3, "A")].venue == "away" and r[(3, "A")].goals_against == 3


def test_league_table_points_and_rank(spark, matches):
    t = {r.team: r for r in analytics.league_table(spark, matches).collect()}
    assert (t["A"].points, t["A"].goals_for, t["A"].goals_against, t["A"].position) == (6, 4, 3, 1)
    assert (t["C"].points, t["C"].position) == (4, 2)
    assert (t["B"].points, t["B"].won, t["B"].drawn, t["B"].lost, t["B"].position) == (1, 0, 1, 1, 3)


def test_team_form_windows(spark, matches):
    stats = (analytics.team_match_rows(matches)
             .withColumn("xg", F.lit(1.0)).withColumn("xg_against", F.lit(0.5)))
    f = {(r.team, r.match_no): r for r in analytics.team_form(stats).collect()}
    assert f[("A", 1)].cum_points == 3 and f[("A", 2)].cum_points == 3 and f[("A", 3)].cum_points == 6
    assert f[("A", 3)].form_points_last5 == 6 and f[("A", 3)].form_xg_diff_last5 == pytest.approx(1.5)
    assert f[("A", 3)].position_after == 1


def test_goal_timing_buckets_include_stoppage_time(spark):
    shots = spark.createDataFrame(
        [(2, "PL", 1, 3, 1), (2, "PL", 1, 47, 1), (2, "PL", 2, 46, 1), (2, "PL", 2, 94, 1), (2, "PL", 2, 50, 0)],
        "competition_id long, league string, period long, minute long, is_goal int")
    events = spark.createDataFrame([(2, "PL", 2, 80, "Own Goal For")],
                                   "competition_id long, league string, period long, minute long, type string")
    g = {r.interval: r.goals for r in analytics.goal_timing(shots, events).collect()}
    assert g == {"0-15": 1, "30-45+": 1, "45-60": 1, "75-90+": 2}


def test_shot_zones_excludes_penalties(spark):
    shots = spark.createDataFrame(
        [(2, "PL", 5.0, "Head", "Open Play", 1, 0.5), (2, "PL", 11.0, "Right Foot", "Penalty", 1, 0.76),
         (2, "PL", 30.0, "Left Foot", "Open Play", 0, 0.02)],
        "competition_id long, league string, distance double, body_part string, shot_type string, "
        "is_goal int, statsbomb_xg double")
    z = {(r.distance_band, r.body_part): r for r in analytics.shot_zones(shots).collect()}
    assert set(z) == {("0-6 yd", "Head"), ("25+ yd", "Left Foot")}
    assert z[("0-6 yd", "Head")].conversion_pct == 100.0
