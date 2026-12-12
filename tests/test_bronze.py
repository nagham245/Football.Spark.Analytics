"""Tests for src/bronze.py: league config, match_id parsing, stored schemas, end-to-end on tiny files."""
import json

import pytest
from pyspark.sql import functions as F

import bronze
import config
from utils import load_schema


def test_resolve_leagues_default_is_premier_league():
    (pl,) = config.resolve_leagues(None)
    assert (pl.competition_id, pl.season_id, pl.name) == (2, 27, "Premier League")


def test_resolve_leagues_rejects_unknown():
    with pytest.raises(ValueError):
        config.resolve_leagues(["XX"])


def test_all_four_leagues_are_2015_16():
    assert {lg.season_id for lg in config.LEAGUES.values()} == {27}
    assert {lg.competition_id for lg in config.LEAGUES.values()} == {2, 11, 12, 7}


def test_match_id_from_path(spark):
    df = spark.createDataFrame([("file:///D:/x/data/raw/events/3754217.json",),
                                ("/home/u/data/raw/lineups/42.json",)], ["_source_file"])
    assert [r.m for r in df.select(bronze.match_id_from_path().alias("m")).collect()] == [3754217, 42]


@pytest.mark.parametrize("name", ["events", "matches", "lineups"])
def test_stored_schemas_load(name):
    schema = load_schema(name)
    assert len(schema.fields) > 2


def test_events_schema_has_fields_the_pipeline_uses():
    names = {f.name for f in load_schema("events").fields}
    assert {"id", "type", "team", "player", "location", "shot", "pass", "under_pressure"} <= names


def _write_tiny_raw(tmp_path):
    raw = tmp_path / "raw"
    for d in ("matches", "events", "lineups"):
        (raw / d).mkdir(parents=True)
    matches = [{"match_id": 1, "match_date": "2015-08-08", "match_week": 1,
                "competition": {"competition_id": 2, "competition_name": "Premier League"},
                "season": {"season_id": 27, "season_name": "2015/2016"},
                "home_team": {"home_team_name": "A"}, "away_team": {"away_team_name": "B"},
                "home_score": 1, "away_score": 0}]
    (raw / "matches" / "2_27.json").write_text(json.dumps(matches))
    events = [{"id": "e1", "index": 1, "period": 1, "minute": 0, "second": 0, "timestamp": "00:00:00.000",
               "type": {"id": 35, "name": "Starting XI"}, "team": {"id": 1, "name": "A"}},
              {"id": "e2", "index": 2, "period": 1, "minute": 10, "second": 5, "timestamp": "00:10:05.000",
               "type": {"id": 16, "name": "Shot"}, "team": {"id": 1, "name": "A"},
               "player": {"id": 9, "name": "P"}, "location": [110.0, 40.0],
               "shot": {"statsbomb_xg": 0.3, "outcome": {"id": 97, "name": "Goal"}}}]
    (raw / "events" / "1.json").write_text(json.dumps(events))
    lineups = [{"team_id": 1, "team_name": "A", "lineup": [{"player_id": 9, "player_name": "P"}]}]
    (raw / "lineups" / "1.json").write_text(json.dumps(lineups))
    return raw


def test_run_end_to_end_on_tiny_files(spark, tmp_path):
    raw = _write_tiny_raw(tmp_path)
    out = tmp_path / "bronze"
    summary = bronze.run(config.resolve_leagues(["PL"]), raw, out, spark=spark)
    assert summary["matches"] == 1 and summary["events_rows"] == 2 and summary["lineups_rows"] == 1
    ev = spark.read.parquet(str(out / "events"))
    row = ev.filter(F.col("id") == "e2").first()
    assert row.match_id == 1 and row.league == "Premier League" and row.competition_id == 2
    assert row.shot.statsbomb_xg == pytest.approx(0.3)
