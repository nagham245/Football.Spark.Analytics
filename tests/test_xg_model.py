"""Tests for src/xg_model.py: leakage guards, match-based split, metrics."""
import pytest
from pyspark.sql import functions as F

import xg_model


def _shots(spark, n_matches=40, per_match=5):
    rows = []
    for m in range(n_matches):
        for k in range(per_match):
            goal = int((m + k) % 7 == 0)
            rows.append((m, f"e{m}_{k}", "Open Play" if k else "Penalty", "Right Foot" if k % 2 else "Head",
                         "Normal", "Regular Play", 10.0 + k, 0.5, 1, 0, 2.0, True, False, False, False,
                         goal, 0.1 + 0.5 * goal))
    return spark.createDataFrame(rows, "match_id long, event_id string, shot_type string, body_part string, "
                                       "technique string, play_pattern string, distance double, angle double, "
                                       "opponents_in_cone int, opponents_within_5y int, gk_distance_to_goal double, "
                                       "first_time boolean, under_pressure boolean, one_on_one boolean, "
                                       "open_goal boolean, is_goal int, statsbomb_xg double")


def test_statsbomb_xg_and_post_shot_fields_are_not_features():
    used = set(xg_model.NUMERIC + xg_model.BOOLEAN + xg_model.CATEGORICAL)
    assert not used & {"statsbomb_xg", "outcome", "is_goal", "end_x", "end_y", "end_z", "label"}


def test_model_frame_excludes_penalties_and_splits_by_match(spark):
    df = xg_model.model_frame(_shots(spark))
    assert df.filter(F.col("shot_type") == "Penalty").count() == 0
    per_match = df.groupBy("match_id").agg(F.countDistinct("is_test").alias("n"), F.countDistinct("fold").alias("f"))
    assert per_match.filter("n > 1 or f > 1").count() == 0  # a match is never split
    assert 0 < df.filter("is_test").count() < df.count()


def test_body_group_mapping(spark):
    df = xg_model.model_frame(_shots(spark).withColumn("body_part", F.lit("Other")))
    assert {r.body_group for r in df.select("body_group").distinct().collect()} == {"Other"}


def test_prob_metrics_perfect_and_constant(spark):
    df = spark.createDataFrame([(1.0, 0.99), (0.0, 0.01), (1.0, 0.98), (0.0, 0.02)], "label double, p double")
    m = xg_model.prob_metrics(df, "p")
    assert m["roc_auc"] == pytest.approx(1.0) and m["brier"] < 0.001 and m["n"] == 4
    c = xg_model.prob_metrics(df.withColumn("p", F.lit(0.5)), "p")
    assert c["log_loss"] == pytest.approx(0.6931, abs=1e-3) and c["brier"] == pytest.approx(0.25)


def test_calibration_bins(spark):
    df = spark.createDataFrame([(1.0, 0.95), (0.0, 0.05), (0.0, 0.15), (1.0, 1.0)], "label double, p double")
    rows = {r.bin: r for r in xg_model.calibration(df, "p").collect()}
    assert rows[9].shots == 2 and rows[9].observed_rate == 1.0 and rows[0].shots == 1


def test_pipeline_fits_on_tiny_data(spark):
    df = xg_model.model_frame(_shots(spark))
    pipe, _ = xg_model.candidates()["logistic_regression"]
    model = pipe.fit(df)
    out = model.transform(df).select("probability").first()
    assert 0.0 <= out.probability[1] <= 1.0
