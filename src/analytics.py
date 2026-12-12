"""Stage 3 - Spark analytics: silver tables -> gold summary tables.

Every gold table is computed by Spark (DataFrame API and Spark SQL) and is
small enough for the dashboard to load directly. Spark features used here:
  * Spark SQL on temporary views         league table, home/away, league comparison
  * joins (broadcast for small tables)   shots/passes/events x matches, players x minutes
  * window functions                     rank, cumulative points, rolling 5-match form
  * aggregations and conditional sums    team, player and timing statistics

Gold tables (data/processed/gold, partitioned by competition_id):
  league_table, team_match_stats, team_form, home_away, league_comparison,
  team_season, player_season, goal_timing, shot_zones, shots_map, pass_network

Run:  python src/analytics.py --leagues PL
"""
from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from pyspark.sql import DataFrame, SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

import config  # noqa: E402
from utils import get_spark, setup_logging  # noqa: E402

logger = logging.getLogger("analytics")


def _sum_if(cond, value=1):
    return F.sum(F.when(cond, value).otherwise(0))


# --------------------------------------------------------------------------- team level
def team_match_rows(matches: DataFrame) -> DataFrame:
    """Two rows per match (home view, away view) with goals for/against and points."""
    home = matches.select("competition_id", "league", "match_id", "match_date", "match_week",
                          F.col("home_team").alias("team"), F.col("away_team").alias("opponent"),
                          F.lit("home").alias("venue"), F.col("home_score").alias("goals_for"),
                          F.col("away_score").alias("goals_against"))
    away = matches.select("competition_id", "league", "match_id", "match_date", "match_week",
                          F.col("away_team").alias("team"), F.col("home_team").alias("opponent"),
                          F.lit("away").alias("venue"), F.col("away_score").alias("goals_for"),
                          F.col("home_score").alias("goals_against"))
    rows = home.unionByName(away)
    return rows.withColumn(
        "points", F.when(F.col("goals_for") > F.col("goals_against"), 3)
        .when(F.col("goals_for") == F.col("goals_against"), 1).otherwise(0))


def league_table(spark: SparkSession, matches: DataFrame) -> DataFrame:
    """Final table via Spark SQL, ranked within each league with a window function."""
    team_match_rows(matches).createOrReplaceTempView("team_matches")
    return spark.sql("""
        SELECT competition_id, league, team,
               COUNT(*)                                   AS played,
               SUM(CASE WHEN points = 3 THEN 1 ELSE 0 END) AS won,
               SUM(CASE WHEN points = 1 THEN 1 ELSE 0 END) AS drawn,
               SUM(CASE WHEN points = 0 THEN 1 ELSE 0 END) AS lost,
               SUM(goals_for)                             AS goals_for,
               SUM(goals_against)                         AS goals_against,
               SUM(goals_for) - SUM(goals_against)        AS goal_difference,
               SUM(points)                                AS points,
               RANK() OVER (PARTITION BY competition_id
                            ORDER BY SUM(points) DESC, SUM(goals_for) - SUM(goals_against) DESC,
                                     SUM(goals_for) DESC) AS position
        FROM team_matches
        GROUP BY competition_id, league, team
    """)


def team_match_stats(matches: DataFrame, shots: DataFrame, passes: DataFrame, events: DataFrame) -> DataFrame:
    """Per team per match: result, xG, shots, passing and possession share."""
    tm = team_match_rows(matches)
    s = shots.groupBy("match_id", "team").agg(
        F.count("*").alias("shots"),
        _sum_if(F.col("outcome").isin("Goal", "Saved", "Saved to Post")).alias("shots_on_target"),
        F.round(F.sum("statsbomb_xg"), 3).alias("xg"),
        F.round(F.sum(F.when(F.col("shot_type") != "Penalty", F.col("statsbomb_xg"))), 3).alias("npxg"))
    p = passes.groupBy("match_id", "team").agg(
        F.count("*").alias("passes"),
        _sum_if(F.col("completed")).alias("passes_completed"),
        _sum_if(F.col("outcome_known")).alias("passes_known"),
        _sum_if(F.col("is_progressive") & F.col("completed")).alias("progressive_passes"))
    # possession share = share of on-ball events while the team was in possession
    poss = (events.filter(~F.col("is_system_event"))
            .groupBy("match_id", F.col("possession_team").alias("team")).count()
            .withColumn("possession_pct", F.round(100 * F.col("count") / F.sum("count").over(
                Window.partitionBy("match_id")), 1)).drop("count"))
    out = (tm.join(s, ["match_id", "team"], "left").join(p, ["match_id", "team"], "left")
           .join(poss, ["match_id", "team"], "left").fillna(0, ["shots", "shots_on_target", "xg", "npxg"]))
    opp = out.select("match_id", F.col("team").alias("opponent"), F.col("xg").alias("xg_against"),
                     F.col("shots").alias("shots_against"))
    return (out.join(opp, ["match_id", "opponent"], "left")
            .withColumn("pass_completion_pct",
                        F.round(100 * F.col("passes_completed") / F.col("passes_known"), 1)))


def team_form(team_stats: DataFrame) -> DataFrame:
    """Window functions over each team's season: cumulative points, rolling 5-match form,
    and league position after every match week."""
    w_team = Window.partitionBy("competition_id", "team").orderBy("match_date", "match_id")
    w_roll = w_team.rowsBetween(-4, 0)
    f = (team_stats.select("competition_id", "league", "team", "match_id", "match_date", "match_week",
                           "venue", "opponent", "goals_for", "goals_against", "points", "xg", "xg_against")
         .withColumn("match_no", F.row_number().over(w_team))
         .withColumn("cum_points", F.sum("points").over(w_team))
         .withColumn("cum_goal_diff", F.sum(F.col("goals_for") - F.col("goals_against")).over(w_team))
         .withColumn("form_points_last5", F.sum("points").over(w_roll))
         .withColumn("form_xg_diff_last5", F.round(F.sum(F.col("xg") - F.col("xg_against")).over(w_roll), 2)))
    w_pos = Window.partitionBy("competition_id", "match_no").orderBy(F.desc("cum_points"), F.desc("cum_goal_diff"))
    return f.withColumn("position_after", F.rank().over(w_pos))


def team_season(team_stats: DataFrame, table: DataFrame) -> DataFrame:
    agg = team_stats.groupBy("competition_id", "league", "team").agg(
        F.sum("shots").alias("shots"), F.sum("shots_on_target").alias("shots_on_target"),
        F.round(F.sum("xg"), 1).alias("xg"), F.round(F.sum("xg_against"), 1).alias("xg_against"),
        F.round(F.sum("npxg"), 1).alias("npxg"),
        F.round(F.avg("possession_pct"), 1).alias("avg_possession_pct"),
        F.round(100 * F.sum("passes_completed") / F.sum("passes_known"), 1).alias("pass_completion_pct"),
        F.sum("passes").alias("passes"), F.sum("progressive_passes").alias("progressive_passes"))
    t = table.select("competition_id", "team", "position", "points", "goals_for", "goals_against")
    return (agg.join(t, ["competition_id", "team"])
            .withColumn("goals_minus_xg", F.round(F.col("goals_for") - F.col("xg"), 1))
            .withColumn("xg_diff", F.round(F.col("xg") - F.col("xg_against"), 1)))


def home_away(spark: SparkSession, matches: DataFrame, team_stats: DataFrame) -> DataFrame:
    matches.createOrReplaceTempView("m")
    team_stats.createOrReplaceTempView("ts")
    return spark.sql("""
        SELECT m.competition_id, m.league,
               COUNT(*)                                        AS matches,
               ROUND(AVG(home_score), 3)                       AS home_goals_per_match,
               ROUND(AVG(away_score), 3)                       AS away_goals_per_match,
               ROUND(100 * AVG(CASE WHEN result = 'H' THEN 1 ELSE 0 END), 1) AS home_win_pct,
               ROUND(100 * AVG(CASE WHEN result = 'D' THEN 1 ELSE 0 END), 1) AS draw_pct,
               ROUND(100 * AVG(CASE WHEN result = 'A' THEN 1 ELSE 0 END), 1) AS away_win_pct,
               ROUND(AVG(h.xg), 3) AS home_xg_per_match, ROUND(AVG(a.xg), 3) AS away_xg_per_match,
               ROUND(AVG(h.shots), 2) AS home_shots_per_match, ROUND(AVG(a.shots), 2) AS away_shots_per_match,
               ROUND(AVG(h.possession_pct), 1) AS home_possession_pct
        FROM m
        JOIN ts h ON h.match_id = m.match_id AND h.venue = 'home'
        JOIN ts a ON a.match_id = m.match_id AND a.venue = 'away'
        GROUP BY m.competition_id, m.league
    """)


def league_comparison(spark: SparkSession, shots: DataFrame, passes: DataFrame, matches: DataFrame) -> DataFrame:
    shots.createOrReplaceTempView("shots")
    passes.createOrReplaceTempView("passes")
    matches.createOrReplaceTempView("matches")
    return spark.sql("""
        WITH s AS (SELECT competition_id, COUNT(*) AS shots, SUM(is_goal) AS shot_goals,
                          SUM(statsbomb_xg) AS xg, AVG(distance) AS avg_shot_distance,
                          AVG(CASE WHEN body_part = 'Head' THEN 1 ELSE 0 END) AS header_share
                   FROM shots GROUP BY competition_id),
             p AS (SELECT competition_id, COUNT(*) AS passes,
                          SUM(CASE WHEN completed THEN 1 ELSE 0 END) / SUM(CASE WHEN outcome_known THEN 1 ELSE 0 END) AS completion,
                          AVG(length) AS avg_pass_length,
                          AVG(CASE WHEN is_progressive THEN 1 ELSE 0 END) AS progressive_share
                   FROM passes GROUP BY competition_id),
             m AS (SELECT competition_id, league, COUNT(*) AS matches,
                          SUM(home_score + away_score) AS goals FROM matches GROUP BY competition_id, league)
        SELECT m.competition_id, m.league, m.matches, m.goals,
               ROUND(m.goals / m.matches, 2)            AS goals_per_match,
               ROUND(s.shots / m.matches, 1)            AS shots_per_match,
               ROUND(s.xg / m.matches, 2)               AS xg_per_match,
               ROUND(100 * s.shot_goals / s.shots, 1)   AS shot_conversion_pct,
               ROUND(s.xg / s.shots, 3)                 AS xg_per_shot,
               ROUND(s.avg_shot_distance, 1)            AS avg_shot_distance,
               ROUND(100 * s.header_share, 1)           AS header_shot_pct,
               ROUND(p.passes / m.matches, 0)           AS passes_per_match,
               ROUND(100 * p.completion, 1)             AS pass_completion_pct,
               ROUND(p.avg_pass_length, 1)              AS avg_pass_length,
               ROUND(100 * p.progressive_share, 1)      AS progressive_pass_pct
        FROM m JOIN s USING (competition_id) JOIN p USING (competition_id)
    """)


# --------------------------------------------------------------------------- player level
def player_season(events: DataFrame, shots: DataFrame, passes: DataFrame, minutes: DataFrame) -> DataFrame:
    """Season totals and per-90 rates per player and team (join with minutes played)."""
    keys = ["competition_id", "league", "player_id", "team"]
    mins = minutes.groupBy(*keys).agg(
        F.first("player").alias("player"), F.round(F.sum("minutes"), 0).alias("minutes"),
        _sum_if(F.col("minutes") > 0).alias("appearances"), _sum_if(F.col("started")).alias("starts"),
        F.mode("main_position").alias("position"))
    s = shots.groupBy(*keys).agg(
        F.count("*").alias("shots"), F.sum("is_goal").alias("goals"),
        _sum_if((F.col("is_goal") == 1) & (F.col("shot_type") == "Penalty")).alias("penalty_goals"),
        F.round(F.sum("statsbomb_xg"), 2).alias("xg"),
        F.round(F.sum(F.when(F.col("shot_type") != "Penalty", F.col("statsbomb_xg")).otherwise(0)), 2).alias("npxg"))
    p = passes.groupBy(*keys).agg(
        F.count("*").alias("passes"), _sum_if(F.col("completed")).alias("passes_completed"),
        _sum_if(F.col("outcome_known")).alias("passes_known"),
        _sum_if(F.col("is_shot_assist")).alias("key_passes"), _sum_if(F.col("is_goal_assist")).alias("assists"),
        _sum_if(F.col("is_progressive") & F.col("completed")).alias("progressive_passes"))
    e = events.filter(~F.col("is_system_event")).groupBy(*keys).agg(
        _sum_if(F.col("type") == "Pressure").alias("pressures"),
        _sum_if(F.col("type") == "Interception").alias("interceptions"),
        _sum_if(F.col("type") == "Ball Recovery").alias("ball_recoveries"),
        _sum_if(F.col("type") == "Dribble").alias("dribbles"),
        _sum_if(F.col("type") == "Clearance").alias("clearances"),
        _sum_if(F.col("type") == "Carry").alias("carries"))
    out = (mins.join(s, keys, "left").join(p, keys, "left").join(e, keys, "left")
           .fillna(0, ["shots", "goals", "penalty_goals", "xg", "npxg", "passes", "passes_completed",
                       "passes_known", "key_passes", "assists", "progressive_passes", "pressures",
                       "interceptions", "ball_recoveries", "dribbles", "clearances", "carries"]))
    per90 = F.col("minutes") / 90.0
    for c in ["goals", "npxg", "shots", "key_passes", "assists", "progressive_passes", "pressures",
              "interceptions", "ball_recoveries", "dribbles"]:
        out = out.withColumn(f"{c}_p90", F.when(F.col("minutes") > 0, F.round(F.col(c) / per90, 3)))
    return (out.withColumn("pass_completion_pct",
                           F.round(100 * F.col("passes_completed") / F.when(F.col("passes_known") > 0, F.col("passes_known")), 1))
            .withColumn("non_penalty_goals", F.col("goals") - F.col("penalty_goals"))
            .withColumn("npg_minus_npxg", F.round(F.col("non_penalty_goals") - F.col("npxg"), 2)))


# --------------------------------------------------------------------------- shots / timing / networks
def goal_timing(shots: DataFrame, events: DataFrame) -> DataFrame:
    goals = (shots.filter("is_goal = 1").select("competition_id", "league", "period", "minute")
             .unionByName(events.filter(F.col("type") == "Own Goal For")
                          .select("competition_id", "league", "period", "minute")))
    bucket = F.when(F.col("period") == 1, F.least(F.floor(F.col("minute") / 15) * 15, F.lit(30))) \
              .otherwise(F.least(F.greatest(F.floor(F.col("minute") / 15) * 15, F.lit(45)), F.lit(75)))
    labels = F.create_map(*[x for k, v in {0: "0-15", 15: "15-30", 30: "30-45+", 45: "45-60",
                                           60: "60-75", 75: "75-90+"}.items() for x in (F.lit(k), F.lit(v))])
    return (goals.withColumn("interval_start", bucket.cast("int"))
            .groupBy("competition_id", "league", "interval_start").count().withColumnRenamed("count", "goals")
            .withColumn("interval", labels[F.col("interval_start")]))


def shot_zones(shots: DataFrame) -> DataFrame:
    band = (F.when(F.col("distance") < 6, "0-6 yd").when(F.col("distance") < 12, "6-12 yd")
            .when(F.col("distance") < 18, "12-18 yd").when(F.col("distance") < 25, "18-25 yd").otherwise("25+ yd"))
    return (shots.filter(F.col("shot_type") != "Penalty").withColumn("distance_band", band)
            .groupBy("competition_id", "league", "distance_band", "body_part")
            .agg(F.count("*").alias("shots"), F.sum("is_goal").alias("goals"),
                 F.round(F.avg("statsbomb_xg"), 3).alias("avg_xg"))
            .withColumn("conversion_pct", F.round(100 * F.col("goals") / F.col("shots"), 1)))


def shots_map(shots: DataFrame, matches: DataFrame) -> DataFrame:
    m = matches.select("match_id", "match_date", "home_team", "away_team")
    return shots.join(F.broadcast(m), "match_id").select(
        "competition_id", "league", "match_id", "match_date", "home_team", "away_team", "event_id",
        "team", "player_id", "player", "period", "minute", "second", "x", "y", "end_x", "end_y",
        "outcome", "is_goal", "statsbomb_xg", "shot_type", "body_part", "play_pattern", "distance", "angle")


def pass_network(passes: DataFrame, min_passes: int = 15) -> DataFrame:
    """Season pass network per team: completed passes between player pairs, with the
    passer's and receiver's average pass locations as node positions."""
    c = passes.filter(F.col("completed") & F.col("recipient_id").isNotNull())
    pos = (c.groupBy("competition_id", "team", "player_id")
           .agg(F.round(F.avg("x"), 1).alias("avg_x"), F.round(F.avg("y"), 1).alias("avg_y")))
    edges = (c.groupBy("competition_id", "league", "team", "player_id", "player", "recipient_id", "recipient")
             .agg(F.count("*").alias("passes")).filter(F.col("passes") >= min_passes))
    p1 = pos.select("competition_id", "team", "player_id", F.col("avg_x").alias("x"), F.col("avg_y").alias("y"))
    p2 = pos.select("competition_id", "team", F.col("player_id").alias("recipient_id"),
                    F.col("avg_x").alias("recipient_x"), F.col("avg_y").alias("recipient_y"))
    return edges.join(p1, ["competition_id", "team", "player_id"], "left").join(
        p2, ["competition_id", "team", "recipient_id"], "left")


# --------------------------------------------------------------------------- run
def write_gold(df: DataFrame, gold: Path, name: str) -> None:
    (df.repartition("competition_id").write.mode("overwrite").partitionBy("competition_id")
       .parquet(str(gold / name)))
    logger.info("Wrote gold/%s", name)


def run(leagues, silver: Path = config.SILVER, gold: Path = config.GOLD,
        reports: Path = config.REPORTS, spark: SparkSession | None = None) -> dict:
    spark = spark or get_spark("fsa-gold")
    sel = F.col("competition_id").isin([lg.competition_id for lg in leagues])
    t = {n: spark.read.parquet(str(silver / n)).filter(sel)
         for n in ("events", "shots", "passes", "matches", "player_minutes")}
    t["events"] = t["events"].select("competition_id", "league", "match_id", "team", "player_id", "type",
                                     "possession_team", "is_system_event", "period", "minute").cache()

    table = league_table(spark, t["matches"])
    stats = team_match_stats(t["matches"], t["shots"], t["passes"], t["events"]).cache()
    out = {
        "league_table": table,
        "team_match_stats": stats,
        "team_form": team_form(stats),
        "team_season": team_season(stats, table),
        "home_away": home_away(spark, t["matches"], stats),
        "league_comparison": league_comparison(spark, t["shots"], t["passes"], t["matches"]),
        "player_season": player_season(t["events"], t["shots"], t["passes"], t["player_minutes"]),
        "goal_timing": goal_timing(t["shots"], t["events"]),
        "shot_zones": shot_zones(t["shots"]),
        "shots_map": shots_map(t["shots"], t["matches"]),
        "pass_network": pass_network(t["passes"]),
    }
    for name, df in out.items():
        write_gold(df, gold, name)

    # Evidence for the report: physical plan of a join (broadcast of the small match table).
    plans = reports / "spark_plans"
    plans.mkdir(parents=True, exist_ok=True)
    plan = shots_map(t["shots"], t["matches"])._jdf.queryExecution().executedPlan().toString()
    (plans / "shots_x_matches_join.txt").write_text(plan, encoding="utf-8")
    stats.unpersist()
    t["events"].unpersist()
    return {n: spark.read.parquet(str(gold / n)).filter(sel).count() for n in out}


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--leagues", nargs="+", default=config.DEFAULT_LEAGUES)
    p.add_argument("--silver", default=str(config.SILVER))
    p.add_argument("--gold", default=str(config.GOLD))
    p.add_argument("--reports", default=str(config.REPORTS))
    p.add_argument("--log-level", default="INFO")
    return p.parse_args(argv)


def main(argv=None) -> int:
    a = parse_args(argv)
    setup_logging(a.log_level)
    counts = run(config.resolve_leagues(a.leagues), Path(a.silver), Path(a.gold), Path(a.reports))
    for n, c in counts.items():
        logger.info("gold/%-18s %8d rows", n, c)
    return 0


if __name__ == "__main__":
    sys.exit(main())
