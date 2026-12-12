"""Tests for the cleaning rules in src/clean.py on tiny hand-made rows."""
import pytest
from pyspark.sql import Row
from pyspark.sql import functions as F

import clean
from utils import load_schema


def _events(spark, rows):
    """Build bronze-shaped events using the real stored schema (+ key columns)."""
    schema = load_schema("events")
    df = spark.createDataFrame(rows, schema)
    return (df.withColumn("match_id", F.lit(1).cast("long")).withColumn("competition_id", F.lit(2).cast("long"))
            .withColumn("season_id", F.lit(27).cast("long")).withColumn("league", F.lit("Premier League")))


def _ev(id_, type_, **kw):
    base = dict(id=id_, index=kw.pop("index", 1), period=1, minute=kw.pop("minute", 1), second=0,
                timestamp="00:01:00.000", type=Row(id=1, name=type_), team=Row(id=1, name="A"),
                possession=1, possession_team=Row(id=1, name="A"), play_pattern=Row(id=1, name="Regular Play"))
    base.update(kw)
    return base


def _rows(spark, dicts):
    names = [f.name for f in load_schema("events").fields]
    return _events(spark, [tuple(d.get(n) for n in names) for d in dicts])


def test_off_pitch_location_is_clipped_and_flagged(spark):
    df = _rows(spark, [_ev("a", "Pass", location=[120.9, 2.8], player=Row(id=1, name="P"))])
    r = clean.clean_events(df).first()
    assert r.x == 120.0 and r.y == pytest.approx(2.8) and r.flag_location_clipped


def test_negative_duration_becomes_null(spark):
    df = _rows(spark, [_ev("a", "Dribble", duration=-2660.4, player=Row(id=1, name="P"))])
    r = clean.clean_events(df).first()
    assert r.duration is None and r.flag_negative_duration


def test_null_under_pressure_means_false_and_system_events_flagged(spark):
    df = _rows(spark, [_ev("a", "Half Start"), _ev("b", "Pass", under_pressure=True, player=Row(id=1, name="P"))])
    out = {r.event_id: r for r in clean.clean_events(df).collect()}
    assert out["a"].under_pressure is False and out["a"].is_system_event
    assert out["b"].under_pressure is True and not out["b"].is_system_event


def test_duplicates_dropped(spark):
    df = _rows(spark, [_ev("a", "Pass", index=1), _ev("a", "Pass", index=2), _ev("b", "Pass", index=3)])
    assert clean.duplicate_ids(df).count() == 1
    assert clean.dedupe_events(df).count() == 2


def test_null_pass_outcome_recoded_complete(spark):
    p = Row(**{f.name: None for f in load_schema("events")["pass"].dataType.fields})
    p_unknown = p.asDict(); p_unknown["outcome"] = Row(id=1, name="Unknown")
    df = _rows(spark, [_ev("a", "Pass", location=[60.0, 40.0], **{"pass": p}),
                       _ev("b", "Pass", location=[60.0, 40.0], **{"pass": Row(**p_unknown)})])
    out = {r.event_id: r for r in clean.build_passes(df).collect()}
    assert out["a"].outcome == "Complete" and out["a"].completed and out["a"].outcome_known
    assert out["b"].outcome == "Unknown" and not out["b"].completed and not out["b"].outcome_known


def _shot(ff):
    fields = {f.name: None for f in load_schema("events")["shot"].dataType.fields}
    fields.update(outcome=Row(id=97, name="Goal"), statsbomb_xg=0.4, type=Row(id=87, name="Open Play"),
                  freeze_frame=ff)
    return Row(**fields)


def _ff(x, y, teammate, pos="Center Back"):
    return Row(location=[x, y], player=Row(id=1, name="d"), position=Row(id=1, name=pos), teammate=teammate)


def test_shot_geometry_and_freeze_frame_features(spark):
    ff = [_ff(113.0, 40.0, False),            # opponent inside the cone, 3 yards away
          _ff(119.0, 40.0, False, "Goalkeeper"),  # goalkeeper 1 yard from goal centre, in cone
          _ff(100.0, 10.0, False),            # opponent far outside the cone
          _ff(116.0, 41.0, True)]             # teammate: ignored
    df = _rows(spark, [_ev("s", "Shot", location=[110.0, 40.0], player=Row(id=1, name="P"), shot=_shot(ff)),
                       _ev("pen", "Shot", location=[108.0, 40.0], player=Row(id=1, name="P"), shot=_shot(None))])
    out = {r.event_id: r for r in clean.build_shots(df).collect()}
    s = out["s"]
    assert s.distance == pytest.approx(10.0)
    assert s.angle == pytest.approx(2 * __import__("math").atan(4 / 10))
    assert s.opponents_in_cone == 2 and s.opponents_within_5y == 1
    assert s.gk_distance_to_goal == pytest.approx(1.0)
    assert s.is_goal == 1
    assert out["pen"].opponents_in_cone is None and not out["pen"].has_freeze_frame


def test_clock_to_minutes(spark):
    df = spark.createDataFrame([("00:00",), ("68:38",), ("90:30",)], ["c"])
    vals = [r.m for r in df.select(clean.clock_to_minutes(F.col("c")).alias("m")).collect()]
    assert vals == pytest.approx([0.0, 68 + 38 / 60, 90.5])


def test_match_result_column(spark):
    m = spark.createDataFrame(
        [(2, 27, "Premier League", 1, "2015-08-08", "15:00", 1, "A", "B", 2, 0),
         (2, 27, "Premier League", 2, "2015-08-08", "15:00", 1, "C", "D", 1, 1)],
        "competition_id long, season_id long, league string, match_id long, match_date string, kick_off string, "
        "match_week long, h string, a string, home_score long, away_score long")
    m = (m.withColumn("home_team", F.struct(F.col("h").alias("home_team_name")))
          .withColumn("away_team", F.struct(F.col("a").alias("away_team_name")))
          .withColumn("stadium", F.struct(F.lit("S").alias("name")))
          .withColumn("referee", F.struct(F.lit("R").alias("name"))))
    res = {r.match_id: r.result for r in clean.build_matches(m).collect()}
    assert res == {1: "H", 2: "D"}


def test_r10_team_names_standardised_by_id(spark):
    from pyspark.sql import functions as F
    import clean
    matches = spark.createDataFrame(
        [((147, "Olympique de Marseille"), (140, "Stade Malherbe Caen"))],
        "home_team struct<home_team_id:int,home_team_name:string>, "
        "away_team struct<away_team_id:int,away_team_name:string>")
    events = spark.createDataFrame(
        [("e1", (147, "Marseille"), (140, "Caen")), ("e2", (147, "Olympique de Marseille"), (147, "Marseille")),
         ("e3", None, None)],
        "id string, team struct<id:int,name:string>, possession_team struct<id:int,name:string>")
    names = clean.canonical_team_names(matches)
    assert clean.team_name_mismatches(events, names) == 1
    out = {r.id: (r.t, r.p) for r in clean.standardise_team_names(events, names)
           .select("id", F.col("team.name").alias("t"), F.col("possession_team.name").alias("p")).collect()}
    assert out == {"e1": ("Olympique de Marseille", "Stade Malherbe Caen"),
                   "e2": ("Olympique de Marseille", "Olympique de Marseille"), "e3": (None, None)}
    lineups = spark.createDataFrame([(140, "Caen")], "team_id int, team_name string")
    assert clean.standardise_lineup_names(lineups, names).first().team_name == "Stade Malherbe Caen"
