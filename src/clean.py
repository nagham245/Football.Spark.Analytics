"""Stage 2 - Cleaning: bronze Parquet -> silver tables + data-quality report.

Silver tables (data/processed/silver, partitioned by competition_id/season_id):
  events          one row per event, flat core columns
  shots           one row per shot, geometry + freeze-frame features
  passes          one row per pass, completion recoded
  matches         one row per match, result and points
  player_minutes  one row per player per match, minutes from lineup timings

Cleaning rules (each one is counted in the quality report). They come from the
Phase 2 validation of Premier League 2015/16:
  R1 duplicate event id                   -> keep first, count dropped
  R2 location outside the 120x80 pitch    -> clip to the boundary, flag
  R3 negative duration                    -> set null, flag
  R4 pass outcome null                    -> "Complete" (StatsBomb: null = completed)
  R5 pass outcome "Unknown"               -> kept, excluded from completion rate
  R6 under_pressure / counterpress null   -> false (StatsBomb: null = not flagged)
  R7 events without player (system events)-> kept in events, excluded from player tables
  R8 shots without freeze frame           -> kept, features null (penalties)
  R9 match score vs goals in event stream -> must match (own goals included)
  R10 one team, several names             -> one canonical name per team id (the name in
                                             the matches file); found in Ligue 1, where
                                             Marseille and Caen are spelled two ways

Run:  python src/clean.py --leagues PL
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from pyspark.sql import DataFrame, SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

import config  # noqa: E402
from utils import get_spark, setup_logging  # noqa: E402

logger = logging.getLogger("clean")

X, Y = config.PITCH_X, config.PITCH_Y
KEYS = ["competition_id", "season_id", "league", "match_id"]


# --------------------------------------------------------------------------- helpers
def _clip(c, lo, hi):
    """Clip to [lo, hi] but keep nulls. (Spark's greatest/least skip nulls, so without the
    guard a missing location would silently become 0.)"""
    if isinstance(c, str):
        c = F.col(c)
    return F.when(c.isNull(), F.lit(None)).otherwise(F.least(F.greatest(c, F.lit(lo)), F.lit(hi)))


def clock_to_minutes(col):
    """'MM:SS' (StatsBomb lineup clock, cumulative over the match) -> minutes as double."""
    parts = F.split(col, ":")
    return parts.getItem(0).cast("double") + parts.getItem(1).cast("double") / 60.0


# --------------------------------------------------------------------------- events
def duplicate_ids(bronze_events: DataFrame) -> DataFrame:
    """Event ids that occur more than once (only the id column is shuffled)."""
    return bronze_events.groupBy("id").count().filter("count > 1").select("id")


def dedupe_events(bronze_events: DataFrame) -> DataFrame:
    """R1: keep one row per event id (first by match/index).

    The expensive window over full nested rows only runs if duplicates exist;
    Premier League 2015/16 has none, so normally the input is returned as is.
    """
    if duplicate_ids(bronze_events).limit(1).count() == 0:
        return bronze_events
    w = Window.partitionBy("id").orderBy("match_id", "index")
    return (bronze_events.withColumn("_rn", F.row_number().over(w))
            .filter("_rn = 1").drop("_rn"))


def canonical_team_names(bronze_matches: DataFrame) -> DataFrame:
    """R10: team_id -> one name, taken from the matches file (home and away sides)."""
    home = bronze_matches.select(F.col("home_team.home_team_id").alias("team_id"),
                                 F.col("home_team.home_team_name").alias("canonical"))
    away = bronze_matches.select(F.col("away_team.away_team_id").alias("team_id"),
                                 F.col("away_team.away_team_name").alias("canonical"))
    return home.unionByName(away).groupBy("team_id").agg(F.max("canonical").alias("canonical"))


def team_name_mismatches(bronze_events: DataFrame, names: DataFrame) -> int:
    """Event rows whose team name differs from the canonical name (counted for the report)."""
    return (bronze_events.select(F.col("team.id").alias("team_id"), F.col("team.name").alias("name"))
            .join(F.broadcast(names), "team_id").filter(F.col("name") != F.col("canonical")).count())


def team_name_mismatches_by_league(bronze_events: DataFrame, names: DataFrame) -> dict[str, int]:
    """R10 count per league (same rule as team_name_mismatches)."""
    rows = (bronze_events.select("league", F.col("team.id").alias("team_id"), F.col("team.name").alias("name"))
            .join(F.broadcast(names), "team_id").filter(F.col("name") != F.col("canonical"))
            .groupBy("league").count().collect())
    return {r["league"]: int(r["count"]) for r in rows}


def standardise_team_names(ev: DataFrame, names: DataFrame) -> DataFrame:
    """R10: rewrite team.name and possession_team.name with the canonical name (broadcast join on id)."""
    for col in ("team", "possession_team"):
        n = names.select(F.col("team_id").alias(f"_{col}_id"), F.col("canonical").alias(f"_{col}_name"))
        ev = (ev.join(F.broadcast(n), F.col(f"{col}.id") == F.col(f"_{col}_id"), "left")
              .withColumn(col, F.when(F.col(col).isNull(), F.col(col)).otherwise(
                  F.col(col).withField("name", F.coalesce(F.col(f"_{col}_name"), F.col(f"{col}.name")))))
              .drop(f"_{col}_id", f"_{col}_name"))
    return ev


def standardise_lineup_names(lineups: DataFrame, names: DataFrame) -> DataFrame:
    return (lineups.join(F.broadcast(names), "team_id", "left")
            .withColumn("team_name", F.coalesce("canonical", "team_name")).drop("canonical"))


def clean_events(ev: DataFrame) -> DataFrame:
    """Flatten the core event columns and apply rules R2, R3, R6."""
    x, y = F.col("location")[0], F.col("location")[1]
    off_pitch = F.col("location").isNotNull() & ((x < 0) | (x > X) | (y < 0) | (y > Y))
    return ev.select(
        *KEYS,
        F.col("id").alias("event_id"), "index", "period", "timestamp", "minute", "second",
        (F.col("minute") * 60 + F.col("second")).alias("match_second"),
        F.col("type.name").alias("type"),
        F.col("team.id").alias("team_id"), F.col("team.name").alias("team"),
        F.col("player.id").alias("player_id"), F.col("player.name").alias("player"),
        F.col("position.name").alias("position"),
        "possession", F.col("possession_team.name").alias("possession_team"),
        F.col("play_pattern.name").alias("play_pattern"),
        _clip(x, 0.0, X).alias("x"), _clip(y, 0.0, Y).alias("y"),
        off_pitch.alias("flag_location_clipped"),
        F.when(F.col("duration") < 0, None).otherwise(F.col("duration")).alias("duration"),
        (F.col("duration") < 0).alias("flag_negative_duration"),
        F.coalesce("under_pressure", F.lit(False)).alias("under_pressure"),
        F.coalesce("counterpress", F.lit(False)).alias("counterpress"),
        F.col("player").isNull().alias("is_system_event"),
    )


# --------------------------------------------------------------------------- shots
def _in_cone_expr(sx: str, sy: str) -> str:
    """SQL lambda body: is point p.location inside the triangle (shot, left post, right post)?"""
    gx, l, r = config.GOAL_X, config.POST_LEFT_Y, config.POST_RIGHT_Y

    def sign(ax, ay, bx, by):
        return f"((p.location[0] - {bx}) * ({ay} - {by}) - ({ax} - {bx}) * (p.location[1] - {by}))"

    d1, d2, d3 = sign(sx, sy, gx, l), sign(gx, l, gx, r), sign(gx, r, sx, sy)
    return (f"NOT ((({d1}) < 0 OR ({d2}) < 0 OR ({d3}) < 0) AND "
            f"(({d1}) > 0 OR ({d2}) > 0 OR ({d3}) > 0))")


def build_shots(bronze_events: DataFrame) -> DataFrame:
    """Shot table with geometry and freeze-frame features (Spark higher-order functions)."""
    s = bronze_events.filter(F.col("type.name") == "Shot")
    gx, gy, l, r = config.GOAL_X, config.GOAL_Y, config.POST_LEFT_Y, config.POST_RIGHT_Y
    sx, sy = _clip(F.col("location")[0], 0.0, X), _clip(F.col("location")[1], 0.0, Y)
    s = s.withColumn("x", sx).withColumn("y", sy)
    ff = "shot.freeze_frame"
    opp = f"filter({ff}, p -> NOT p.teammate)"
    return s.select(
        *KEYS,
        F.col("id").alias("event_id"), "period", "minute", "second",
        F.col("team.name").alias("team"), F.col("player.id").alias("player_id"),
        F.col("player.name").alias("player"), F.col("play_pattern.name").alias("play_pattern"),
        "x", "y",
        F.col("shot.end_location")[0].alias("end_x"), F.col("shot.end_location")[1].alias("end_y"),
        F.get(F.col("shot.end_location"), 2).alias("end_z"),
        F.col("shot.outcome.name").alias("outcome"),
        (F.col("shot.outcome.name") == "Goal").cast("int").alias("is_goal"),
        F.col("shot.statsbomb_xg").alias("statsbomb_xg"),
        F.col("shot.type.name").alias("shot_type"),
        F.col("shot.body_part.name").alias("body_part"),
        F.col("shot.technique.name").alias("technique"),
        F.coalesce("shot.first_time", F.lit(False)).alias("first_time"),
        F.coalesce("shot.one_on_one", F.lit(False)).alias("one_on_one"),
        F.coalesce("shot.open_goal", F.lit(False)).alias("open_goal"),
        F.coalesce("under_pressure", F.lit(False)).alias("under_pressure"),
        F.sqrt((F.lit(gx) - F.col("x")) ** 2 + (F.lit(gy) - F.col("y")) ** 2).alias("distance"),
        F.abs(F.atan2(F.lit(r) - F.col("y"), F.lit(gx) - F.col("x"))
              - F.atan2(F.lit(l) - F.col("y"), F.lit(gx) - F.col("x"))).alias("angle"),
        F.col(ff).isNotNull().alias("has_freeze_frame"),
        F.expr(f"size(filter({opp}, p -> {_in_cone_expr('x', 'y')}))").alias("opponents_in_cone"),
        F.expr(f"size(filter({opp}, p -> sqrt(pow(p.location[0] - x, 2) + pow(p.location[1] - y, 2)) < 5))")
         .alias("opponents_within_5y"),
        F.expr(f"try_element_at(transform(filter({opp}, p -> p.position.name = 'Goalkeeper'), "
               f"p -> sqrt(pow(p.location[0] - {gx}, 2) + pow(p.location[1] - {gy}, 2))), 1)")
         .alias("gk_distance_to_goal"),
    ).withColumn(  # size() of a null array is -1 in Spark; no freeze frame -> null feature
        "opponents_in_cone", F.when(F.col("has_freeze_frame"), F.col("opponents_in_cone"))
    ).withColumn(
        "opponents_within_5y", F.when(F.col("has_freeze_frame"), F.col("opponents_within_5y"))
    )


# --------------------------------------------------------------------------- passes
def build_passes(bronze_events: DataFrame) -> DataFrame:
    p = bronze_events.filter(F.col("type.name") == "Pass")
    outcome = F.coalesce(F.col("pass.outcome.name"), F.lit("Complete"))  # R4
    return p.select(
        *KEYS, F.col("id").alias("event_id"), "period", "minute", "second", "possession",
        F.col("team.name").alias("team"), F.col("player.id").alias("player_id"),
        F.col("player.name").alias("player"),
        F.col("pass.recipient.id").alias("recipient_id"), F.col("pass.recipient.name").alias("recipient"),
        _clip(F.col("location")[0], 0.0, X).alias("x"), _clip(F.col("location")[1], 0.0, Y).alias("y"),
        _clip(F.col("pass.end_location")[0], 0.0, X).alias("end_x"),
        _clip(F.col("pass.end_location")[1], 0.0, Y).alias("end_y"),
        F.col("pass.length").alias("length"), F.col("pass.angle").alias("angle"),
        F.col("pass.height.name").alias("height"), F.col("pass.type.name").alias("pass_type"),
        F.col("pass.body_part.name").alias("body_part"),
        outcome.alias("outcome"),
        (outcome == "Complete").alias("completed"),
        (outcome != "Unknown").alias("outcome_known"),  # R5
        F.coalesce("pass.cross", F.lit(False)).alias("is_cross"),
        F.coalesce("pass.through_ball", F.lit(False)).alias("is_through_ball"),
        F.coalesce("pass.switch", F.lit(False)).alias("is_switch"),
        F.coalesce("pass.shot_assist", F.lit(False)).alias("is_shot_assist"),
        F.coalesce("pass.goal_assist", F.lit(False)).alias("is_goal_assist"),
        F.coalesce("under_pressure", F.lit(False)).alias("under_pressure"),
        # progressive: moves the ball >= 25% closer to the opponent goal centre
        (F.sqrt((120 - F.col("pass.end_location")[0]) ** 2 + (40 - F.col("pass.end_location")[1]) ** 2)
         <= 0.75 * F.sqrt((120 - F.col("location")[0]) ** 2 + (40 - F.col("location")[1]) ** 2))
        .alias("is_progressive"),
    )


# --------------------------------------------------------------------------- matches / minutes
def build_matches(bronze_matches: DataFrame) -> DataFrame:
    m = bronze_matches.select(
        "competition_id", "season_id", "league", "match_id",
        F.to_date("match_date").alias("match_date"), "kick_off", "match_week",
        F.col("home_team.home_team_name").alias("home_team"),
        F.col("away_team.away_team_name").alias("away_team"),
        "home_score", "away_score",
        F.col("stadium.name").alias("stadium"), F.col("referee.name").alias("referee"),
    )
    return m.withColumn(
        "result", F.when(F.col("home_score") > F.col("away_score"), "H")
        .when(F.col("home_score") < F.col("away_score"), "A").otherwise("D"))


def build_player_minutes(bronze_lineups: DataFrame, events: DataFrame) -> DataFrame:
    """Minutes played per player per match from lineup position spells.

    A spell with no end time lasts until the match's last event.
    """
    match_end = events.groupBy("match_id").agg((F.max("match_second") / 60.0).alias("match_end_min"))
    spells = (bronze_lineups
              .select(*KEYS, F.col("team_name").alias("team"), F.explode("lineup").alias("p"))
              .select(*KEYS, "team", F.col("p.player_id").alias("player_id"),
                      F.coalesce("p.player_nickname", "p.player_name").alias("player"),
                      F.explode_outer("p.positions").alias("pos")))
    spells = spells.join(F.broadcast(match_end), "match_id", "left").select(
        *KEYS, "team", "player_id", "player",
        F.col("pos.position").alias("position"),
        clock_to_minutes(F.col("pos.from")).alias("from_min"),
        F.coalesce(clock_to_minutes(F.col("pos.to")), F.col("match_end_min")).alias("to_min"),
        F.col("pos.start_reason").alias("start_reason"))
    w = Window.partitionBy("match_id", "player_id").orderBy(F.desc("spell_min"))
    return (spells.withColumn("spell_min", F.greatest(F.col("to_min") - F.col("from_min"), F.lit(0.0)))
            .withColumn("main_position", F.first("position").over(w))
            .groupBy(*KEYS, "team", "player_id", "player")
            .agg(F.round(F.sum(F.coalesce("spell_min", F.lit(0.0))), 2).alias("minutes"),
                 # started = on the pitch at 00:00. (One PL lineup labels its starters
                 # "Tactical Shift" instead of "Starting XI", so the label is not used.)
                 F.coalesce(F.max(F.col("from_min") == 0), F.lit(False)).alias("started"),
                 F.first("main_position", ignorenulls=True).alias("main_position")))


# --------------------------------------------------------------------------- quality report
# Columns whose nulls are reported per league (silver tables). A null is not always an
# error: e.g. a null pass recipient means the pass did not reach a team-mate.
MISSING_COLUMNS = {
    "events": ["player", "position", "x", "duration", "play_pattern", "possession_team"],
    "shots": ["statsbomb_xg", "end_x", "body_part", "technique", "opponents_in_cone", "gk_distance_to_goal"],
    "passes": ["recipient", "end_x", "length", "height", "body_part"],
    "matches": ["match_date", "home_score", "away_score", "referee", "stadium"],
}


def _by_league(df: DataFrame, **conds) -> dict[str, dict[str, int]]:
    """One Spark pass per table: conditional counts grouped by league.
    Returns {check_name: {league: rows}}."""
    aggs = [F.sum(F.when(c, 1).otherwise(0)).alias(n) for n, c in conds.items()]
    out: dict[str, dict[str, int]] = {n: {} for n in conds}
    for r in df.groupBy("league").agg(*aggs).collect():
        for n in conds:
            out[n][r["league"]] = int(r[n] or 0)
    return out


def score_mismatches(events: DataFrame, shots: DataFrame, matches: DataFrame) -> DataFrame:
    """R9: matches whose goals in the event stream (shot goals in periods 1-4 plus
    'Own Goal For' events) differ from the final score in the matches file."""
    # "Own Goal For" is recorded for the team that BENEFITS, so it counts for that team.
    goals = events.filter(F.col("type") == "Own Goal For").select("match_id", "team")
    shot_goals = shots.filter("is_goal = 1").filter(F.col("period") <= 4).select("match_id", "team")
    all_goals = shot_goals.unionByName(goals).groupBy("match_id", "team").count()
    m = matches.alias("m")
    chk = (m.join(all_goals.alias("h"), (F.col("m.match_id") == F.col("h.match_id")) & (F.col("h.team") == F.col("m.home_team")), "left")
           .join(all_goals.alias("a"), (F.col("m.match_id") == F.col("a.match_id")) & (F.col("a.team") == F.col("m.away_team")), "left")
           .select("m.league", "m.match_id", "m.home_team", "m.away_team",
                   F.coalesce("h.count", F.lit(0)).alias("hg"), F.coalesce("a.count", F.lit(0)).alias("ag"),
                   "m.home_score", "m.away_score"))
    return chk.filter((F.col("hg") != F.col("home_score")) | (F.col("ag") != F.col("away_score")))


def quality_report(bronze_events, events, shots, passes, matches, bronze_matches=None,
                   bronze_lineups=None, renamed: dict[str, int] | None = None) -> list[dict]:
    """Every check returns rows affected, in total and per league; nothing is assumed.

    Each row: {check, description, rows, action, by_league: {league: rows}}.
    """
    b = _by_league(bronze_events, events_raw_rows=F.lit(True))
    ev = _by_league(events, n=F.lit(True), clipped=F.col("flag_location_clipped"),
                    negdur=F.col("flag_negative_duration"), noloc=F.col("x").isNull(),
                    nodur=F.col("duration").isNull(), press=F.col("under_pressure"),
                    system=F.col("is_system_event"))
    pa = _by_league(passes, n=F.lit(True), complete=F.col("outcome") == "Complete",
                    unknown=~F.col("outcome_known"))
    sh = _by_league(shots, n=F.lit(True), noff=~F.col("has_freeze_frame"),
                    noff_pen=~F.col("has_freeze_frame") & (F.col("shot_type") == "Penalty"))
    ma = _by_league(matches, n=F.lit(True))
    leagues = sorted(set(b["events_raw_rows"]) | set(ma["n"]))
    r1 = {lg: b["events_raw_rows"].get(lg, 0) - ev["n"].get(lg, 0) for lg in leagues}

    mism = score_mismatches(events, shots, matches)
    mism_by = {lg: 0 for lg in leagues}
    for r in mism.groupBy("league").count().collect():
        mism_by[r["league"]] = int(r["count"])
    no_events = (matches.join(events.select("match_id").distinct(), "match_id", "left_anti")
                 .groupBy("league").count().collect())
    no_ev_by = {lg: 0 for lg in leagues}
    for r in no_events:
        no_ev_by[r["league"]] = int(r["count"])

    checks = [
        ("events_raw_rows", "Events in bronze", b["events_raw_rows"], None),
        ("R1_duplicate_event_id", "Duplicate event ids dropped", r1, "drop duplicates"),
    ]
    if bronze_matches is not None:
        dup_m = (bronze_matches.groupBy("league", "match_id").count().filter("count > 1")
                 .groupBy("league").agg(F.sum(F.col("count") - 1).alias("n")).collect())
        d = {lg: 0 for lg in leagues}
        d.update({r["league"]: int(r["n"]) for r in dup_m})
        checks.append(("duplicate_match_id", "Duplicate match ids in the matches file", d, "must be 0"))
    if bronze_lineups is not None:
        dup_l = (bronze_lineups.groupBy("league", "match_id", "team_id").count().filter("count > 1")
                 .groupBy("league").agg(F.sum(F.col("count") - 1).alias("n")).collect())
        d = {lg: 0 for lg in leagues}
        d.update({r["league"]: int(r["n"]) for r in dup_l})
        checks.append(("duplicate_lineup", "Duplicate team lineups (same match and team)", d, "must be 0"))
    checks += [
        ("R2_location_clipped", "Locations outside the 120x80 pitch, clipped", ev["clipped"], "clip + flag"),
        ("R3_negative_duration", "Negative durations set to null", ev["negdur"], "null + flag"),
        ("null_location", "Events without location (non-spatial types)", ev["noloc"], "keep"),
        ("null_duration", "Events without duration (instant events, after R3)", ev["nodur"], "keep"),
        ("R4_pass_outcome_null_to_complete", "Passes with null outcome recoded to Complete",
         pa["complete"], "recode"),
        ("R5_pass_outcome_unknown", "Passes with outcome Unknown (excluded from completion %)",
         pa["unknown"], "exclude from rate"),
        ("R6_under_pressure_true", "Events flagged under pressure (null recoded to false)", ev["press"], "recode"),
        ("R7_system_events", "Events without a player (system events)", ev["system"], "exclude from player stats"),
        ("R8_shots_without_freeze_frame", "Shots without freeze frame", sh["noff"], "features null"),
        ("R8b_of_which_penalties", "...of which penalties", sh["noff_pen"], "info"),
    ]
    if renamed is not None:
        checks.append(("R10_team_name_standardised", "Event rows whose team name was replaced by the "
                       "canonical name for that team id", renamed, "rename"))
    checks += [
        ("R9_score_mismatch_matches", "Matches whose event goals differ from the final score", mism_by, "must be 0"),
        ("matches_rows", "Matches", ma["n"], None),
        ("matches_without_events", "Matches without events", no_ev_by, "must be 0"),
        ("events_silver_rows", "Events in silver", ev["n"], None),
        ("shots_rows", "Shots", sh["n"], None),
        ("passes_rows", "Passes", pa["n"], None),
    ]
    rows = []
    for c, desc, by, a in checks:
        by = {lg: int(by.get(lg, 0)) for lg in leagues}
        rows.append({"check": c, "description": desc, "rows": sum(by.values()), "action": a, "by_league": by})
    return rows


def missing_values(tables: dict[str, DataFrame]) -> list[dict]:
    """Null counts per column and league for the columns in MISSING_COLUMNS (one pass per table)."""
    out = []
    for t, cols in MISSING_COLUMNS.items():
        if t not in tables:
            continue
        df = tables[t]
        aggs = [F.count("*").alias("_rows")] + [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in cols]
        for r in df.groupBy("league").agg(*aggs).collect():
            for c in cols:
                n = int(r[c] or 0)
                out.append({"table": t, "column": c, "league": r["league"], "rows": int(r["_rows"]),
                            "nulls": n, "null_pct": round(100.0 * n / r["_rows"], 2) if r["_rows"] else 0.0})
    return sorted(out, key=lambda d: (d["table"], d["column"], d["league"]))


def write_report(rows: list[dict], leagues: list[config.League], out_dir: Path,
                 missing: list[dict] | None = None) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    tag = "_".join(lg.code for lg in leagues)
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    (out_dir / f"data_quality_{tag}.json").write_text(json.dumps(rows, indent=1), encoding="utf-8")
    names = [lg.name for lg in leagues]
    lines = [f"# Data-quality report: {', '.join(names)} 2015/16", "",
             f"Generated by `src/clean.py` on {stamp}. Every number is computed from the data.", "",
             "| Check | Description | " + " | ".join(names) + " | Total | Action |",
             "|---|---|" + "---:|" * (len(names) + 1) + "---|"]
    for r in rows:
        per = " | ".join(f"{r.get('by_league', {}).get(n, 0):,}" for n in names)
        lines.append(f"| {r['check']} | {r['description']} | {per} | {r['rows']:,} | {r['action'] or ''} |")
    if missing:
        (out_dir / f"missing_values_{tag}.json").write_text(json.dumps(missing, indent=1), encoding="utf-8")
        lines += ["", "## Missing values per column (silver)", "",
                  "Null count (and % of the table's rows) per league. Nulls are kept unless a rule above "
                  "says otherwise; most are structural (e.g. a pass with no recipient was not completed).", "",
                  "| Table | Column | " + " | ".join(names) + " |", "|---|---|" + "---:|" * len(names)]
        keyed = {(m["table"], m["column"], m["league"]): m for m in missing}
        for t, cols in MISSING_COLUMNS.items():
            for c in cols:
                cells = []
                for n in names:
                    m = keyed.get((t, c, n))
                    cells.append(f"{m['nulls']:,} ({m['null_pct']:.1f}%)" if m else "–")
                if any(k[0] == t for k in keyed):
                    lines.append(f"| {t} | {c} | " + " | ".join(cells) + " |")
    path = out_dir / f"data_quality_{tag}.md"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


# --------------------------------------------------------------------------- run
def run(leagues, bronze: Path = config.BRONZE, silver: Path = config.SILVER,
        reports: Path = config.REPORTS, spark: SparkSession | None = None) -> list[dict]:
    spark = spark or get_spark("fsa-silver")
    comp_ids = [lg.competition_id for lg in leagues]
    sel = F.col("competition_id").isin(comp_ids) & (F.col("season_id") == 27)
    b_events = spark.read.parquet(str(bronze / "events")).filter(sel)
    b_matches = spark.read.parquet(str(bronze / "matches")).filter(sel)
    b_lineups = spark.read.parquet(str(bronze / "lineups")).filter(sel)

    names = canonical_team_names(b_matches).cache()
    renamed = team_name_mismatches_by_league(b_events, names)
    deduped = standardise_team_names(dedupe_events(b_events), names)
    b_lineups = standardise_lineup_names(b_lineups, names)
    tables = {
        "events": clean_events(deduped),
        "shots": build_shots(deduped),
        "passes": build_passes(deduped),
        "matches": build_matches(b_matches),
    }
    for name, df in tables.items():
        df.write.mode("overwrite").partitionBy("competition_id", "season_id").parquet(str(silver / name))
        logger.info("Wrote silver/%s", name)
    events = spark.read.parquet(str(silver / "events")).filter(sel)
    pm = build_player_minutes(b_lineups, events)
    pm.write.mode("overwrite").partitionBy("competition_id", "season_id").parquet(str(silver / "player_minutes"))
    logger.info("Wrote silver/player_minutes")

    read = {n: spark.read.parquet(str(silver / n)).filter(sel) for n in ("events", "shots", "passes", "matches")}
    rows = quality_report(b_events, read["events"], read["shots"], read["passes"], read["matches"],
                          bronze_matches=b_matches, bronze_lineups=b_lineups, renamed=renamed)
    missing = missing_values(read)
    path = write_report(rows, leagues, reports, missing)
    logger.info("Quality report: %s", path)
    return rows


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--leagues", nargs="+", default=config.DEFAULT_LEAGUES)
    p.add_argument("--bronze", default=str(config.BRONZE))
    p.add_argument("--silver", default=str(config.SILVER))
    p.add_argument("--reports", default=str(config.REPORTS))
    p.add_argument("--log-level", default="INFO")
    return p.parse_args(argv)


def main(argv=None) -> int:
    a = parse_args(argv)
    setup_logging(a.log_level)
    rows = run(config.resolve_leagues(a.leagues), Path(a.bronze), Path(a.silver), Path(a.reports))
    for r in rows:
        logger.info("%-36s %12s  %s", r["check"], f"{r['rows']:,}", r["description"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
