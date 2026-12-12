"""Stage 4 - Machine learning: an expected-goals (xG) model with Spark MLlib.

Objective
  Predict the probability that a non-penalty shot becomes a goal, from
  information available at the moment the shot is taken.

No leakage, by design
  * StatsBomb's own xG is NEVER a feature. It is only a benchmark.
  * Post-shot information (outcome, end location, goalkeeper action) is excluded.
  * Train/test split is by MATCH (hash of match_id): all shots from one match are
    in the same set. Cross-validation folds are also match-based (foldCol).
  * Imputation and scaling are fitted inside the pipeline on training data only.

Models compared: Logistic Regression, Random Forest, Gradient-Boosted Trees,
each tuned with CrossValidator. Metrics on the held-out matches: ROC-AUC,
PR-AUC, log loss, Brier score and a calibration table, next to a base-rate
baseline and the StatsBomb xG benchmark on exactly the same shots.

Run:  python src/xg_model.py --leagues PL
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from pyspark.ml import Pipeline  # noqa: E402
from pyspark.ml.classification import (GBTClassifier, LogisticRegression,  # noqa: E402
                                       RandomForestClassifier)
from pyspark.ml.evaluation import BinaryClassificationEvaluator  # noqa: E402
from pyspark.ml.feature import (Imputer, OneHotEncoder, StandardScaler,  # noqa: E402
                                StringIndexer, VectorAssembler)
from pyspark.ml.functions import vector_to_array  # noqa: E402
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder  # noqa: E402
from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

import config  # noqa: E402
from utils import get_spark, setup_logging  # noqa: E402

logger = logging.getLogger("xg_model")

NUMERIC = ["distance", "angle", "opponents_in_cone", "opponents_within_5y", "gk_distance_to_goal"]
BOOLEAN = ["first_time", "under_pressure", "one_on_one", "open_goal"]
CATEGORICAL = ["body_group", "technique", "shot_type", "play_pattern"]
FEATURES_DOC = {
    "distance": "distance from shot location to goal centre (yards)",
    "angle": "angle subtended by the goal posts from the shot location (radians)",
    "opponents_in_cone": "opponents inside the triangle shot-post-post (freeze frame)",
    "opponents_within_5y": "opponents within 5 yards of the shooter (freeze frame)",
    "gk_distance_to_goal": "goalkeeper distance from goal centre (freeze frame; imputed if missing)",
    "first_time": "shot taken first time", "under_pressure": "shooter under pressure",
    "one_on_one": "one-on-one with the goalkeeper", "open_goal": "open goal",
    "body_group": "Head / Right Foot / Left Foot / Other", "technique": "shot technique",
    "shot_type": "Open Play / Free Kick / Corner", "play_pattern": "how the possession started",
}
EXCLUDED_DOC = {
    "statsbomb_xg": "the provider's own goal probability: target leakage; used only as benchmark",
    "outcome, end_x/end_y/end_z": "known only after the shot: leakage",
    "penalties": "different situation with a near-constant conversion rate; reported separately",
}


def model_frame(shots: DataFrame, test_buckets: int = 5) -> DataFrame:
    """Non-penalty shots with features, label, match-based split and CV fold."""
    s = shots.filter(F.col("shot_type") != "Penalty")
    s = s.withColumn("body_group", F.when(F.col("body_part").isin("Head", "Right Foot", "Left Foot"),
                                          F.col("body_part")).otherwise("Other"))
    for b in BOOLEAN:
        s = s.withColumn(b, F.col(b).cast("double"))
    for n in NUMERIC:
        s = s.withColumn(n, F.col(n).cast("double"))
    h = F.abs(F.xxhash64("match_id"))
    return (s.withColumn("label", F.col("is_goal").cast("double"))
            .withColumn("is_test", (h % test_buckets) == 0)
            .withColumn("fold", ((h / test_buckets).cast("long") % 3).cast("int")))


def feature_stages(scale: bool):
    idx = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in CATEGORICAL]
    ohe = OneHotEncoder(inputCols=[f"{c}_idx" for c in CATEGORICAL],
                        outputCols=[f"{c}_ohe" for c in CATEGORICAL], handleInvalid="keep")
    imp = Imputer(inputCols=NUMERIC, outputCols=[f"{c}_imp" for c in NUMERIC], strategy="median")
    asm = VectorAssembler(inputCols=[f"{c}_imp" for c in NUMERIC] + BOOLEAN + [f"{c}_ohe" for c in CATEGORICAL],
                          outputCol="raw_features" if scale else "features")
    stages = idx + [ohe, imp, asm]
    if scale:
        stages.append(StandardScaler(inputCol="raw_features", outputCol="features"))
    return stages


def candidates(seed: int = 42):
    lr = LogisticRegression(maxIter=100)
    rf = RandomForestClassifier(seed=seed)
    gbt = GBTClassifier(seed=seed, maxIter=60)
    return {
        "logistic_regression": (Pipeline(stages=feature_stages(True) + [lr]),
                                ParamGridBuilder().addGrid(lr.regParam, [0.0, 0.01, 0.1])
                                .addGrid(lr.elasticNetParam, [0.0, 0.5]).build()),
        "random_forest": (Pipeline(stages=feature_stages(False) + [rf]),
                          ParamGridBuilder().addGrid(rf.numTrees, [100, 200])
                          .addGrid(rf.maxDepth, [5, 8]).addGrid(rf.minInstancesPerNode, [5, 20]).build()),
        "gradient_boosted_trees": (Pipeline(stages=feature_stages(False) + [gbt]),
                                   ParamGridBuilder().addGrid(gbt.maxDepth, [3, 5])
                                   .addGrid(gbt.stepSize, [0.05, 0.1]).build()),
    }


def prob_metrics(df: DataFrame, prob_col: str, label_col: str = "label") -> dict:
    """ROC-AUC, PR-AUC, log loss and Brier for a probability column, computed in Spark."""
    eps = 1e-15
    p = F.least(F.greatest(F.col(prob_col), F.lit(eps)), F.lit(1 - eps))
    agg = df.agg(
        F.avg(-(F.col(label_col) * F.log(p) + (1 - F.col(label_col)) * F.log(1 - p))).alias("log_loss"),
        F.avg((F.col(prob_col) - F.col(label_col)) ** 2).alias("brier"),
        F.avg(prob_col).alias("mean_pred"), F.avg(label_col).alias("goal_rate"), F.count("*").alias("n")).first()
    ev = BinaryClassificationEvaluator(rawPredictionCol=prob_col, labelCol=label_col)
    return {"roc_auc": ev.setMetricName("areaUnderROC").evaluate(df),
            "pr_auc": ev.setMetricName("areaUnderPR").evaluate(df),
            "log_loss": agg.log_loss, "brier": agg.brier, "mean_pred": agg.mean_pred,
            "goal_rate": agg.goal_rate, "n": agg.n}


def calibration(df: DataFrame, prob_col: str, bins: int = 10) -> DataFrame:
    return (df.withColumn("bin", F.least(F.floor(F.col(prob_col) * bins), F.lit(bins - 1)).cast("int"))
            .groupBy("bin").agg(F.count("*").alias("shots"), F.round(F.avg(prob_col), 4).alias("mean_predicted"),
                                F.round(F.avg("label"), 4).alias("observed_rate"))
            .orderBy("bin"))


def run(leagues, silver: Path = config.SILVER, gold: Path = config.GOLD, reports: Path = config.REPORTS,
        models_dir: Path = config.PROCESSED / "models", spark: SparkSession | None = None,
        quick: bool = False) -> dict:
    spark = spark or get_spark("fsa-xg")
    tag = "_".join(lg.code for lg in leagues)
    sel = F.col("competition_id").isin([lg.competition_id for lg in leagues])
    data = model_frame(spark.read.parquet(str(silver / "shots")).filter(sel)).cache()
    train, test = data.filter(~F.col("is_test")).cache(), data.filter("is_test").cache()
    info = {"leagues": [lg.name for lg in leagues], "shots_non_penalty": data.count(),
            "train_shots": train.count(), "test_shots": test.count(),
            "train_matches": train.select("match_id").distinct().count(),
            "test_matches": test.select("match_id").distinct().count(),
            "matches_in_both": train.select("match_id").intersect(test.select("match_id")).count(),
            "train_goal_rate": train.agg(F.avg("label")).first()[0]}
    assert info["matches_in_both"] == 0, "match-based split violated"

    results, best = {}, None
    evaluator = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC")
    for name, (pipe, grid) in candidates().items():
        if quick:
            grid = grid[:1]
        t0 = time.time()
        cv = CrossValidator(estimator=pipe, estimatorParamMaps=grid, evaluator=evaluator,
                            foldCol="fold", parallelism=2, seed=42)
        cvm = cv.fit(train)
        pred = cvm.bestModel.transform(test).withColumn("xg_pred", vector_to_array("probability")[1])
        m = prob_metrics(pred, "xg_pred")
        m.update(cv_auc_mean=max(cvm.avgMetrics), fit_seconds=round(time.time() - t0, 1),
                 best_params={p.name: v for p, v in cvm.bestModel.stages[-1].extractParamMap().items()
                              if p.name in {"regParam", "elasticNetParam", "numTrees", "maxDepth",
                                            "minInstancesPerNode", "maxIter", "stepSize"}})
        results[name] = m
        logger.info("%s: test AUC %.3f, log loss %.4f, Brier %.4f (%.0fs)", name, m["roc_auc"],
                    m["log_loss"], m["brier"], m["fit_seconds"])
        if best is None or m["log_loss"] < results[best[0]]["log_loss"]:
            best = (name, cvm.bestModel, pred)

    base = info["train_goal_rate"]
    results["baseline_constant_rate"] = prob_metrics(test.withColumn("p", F.lit(base)), "p")
    results["statsbomb_xg_benchmark"] = prob_metrics(test, "statsbomb_xg")

    name, model, pred = best
    model.write().overwrite().save(str(models_dir / f"xg_{tag}"))
    cal = (calibration(pred, "xg_pred").withColumn("source", F.lit(name))
           .unionByName(calibration(test, "statsbomb_xg").withColumn("source", F.lit("statsbomb_xg"))))
    importances = []
    clf = model.stages[-1]
    asm = [s for s in model.stages if isinstance(s, VectorAssembler)][0]
    attrs = pred.schema[asm.getOutputCol()].metadata.get("ml_attr", {}).get("attrs", {})
    names = {a["idx"]: a["name"] for group in attrs.values() for a in group}
    weights = (clf.featureImportances.toArray() if hasattr(clf, "featureImportances")
               else clf.coefficients.toArray())
    importances = sorted(({"feature": names.get(i, str(i)), "importance": float(w)} for i, w in enumerate(weights)),
                         key=lambda d: -abs(d["importance"]))

    comp = leagues[0].competition_id if len(leagues) == 1 else 0
    out_pred = pred.select("competition_id", "league", "match_id", "event_id", "team", "player", "x", "y",
                           "label", "xg_pred", "statsbomb_xg")
    out_pred.write.mode("overwrite").parquet(str(gold / f"xg_test_predictions_{tag}"))
    cal.withColumn("model_tag", F.lit(tag)).write.mode("overwrite").parquet(str(gold / f"xg_calibration_{tag}"))

    report = {"model_tag": tag, "competition_id": comp, "best_model": name, "data": info,
              "features": FEATURES_DOC, "excluded": EXCLUDED_DOC, "metrics_test": results,
              "feature_importance": importances[:20]}
    rdir = reports / "model"
    rdir.mkdir(parents=True, exist_ok=True)
    (rdir / f"xg_metrics_{tag}.json").write_text(json.dumps(report, indent=1, default=float), encoding="utf-8")
    _write_markdown(report, cal.collect(), rdir / f"xg_metrics_{tag}.md")
    for d in (data, train, test):
        d.unpersist()
    return report


def _write_markdown(r: dict, cal_rows, path: Path) -> None:
    lines = [f"# xG model results: {', '.join(r['data']['leagues'])} 2015/16", "",
             "Generated by `src/xg_model.py`. Test set = shots from held-out matches (no match in both sets).", "",
             f"- Non-penalty shots: {r['data']['shots_non_penalty']:,} "
             f"(train {r['data']['train_shots']:,} from {r['data']['train_matches']} matches, "
             f"test {r['data']['test_shots']:,} from {r['data']['test_matches']} matches)",
             f"- Best model by test log loss: **{r['best_model']}**", "",
             "| Model | ROC-AUC | PR-AUC | Log loss | Brier | Mean predicted | Goal rate |",
             "|---|---:|---:|---:|---:|---:|---:|"]
    for k, m in r["metrics_test"].items():
        lines.append(f"| {k} | {m['roc_auc']:.3f} | {m['pr_auc']:.3f} | {m['log_loss']:.4f} | "
                     f"{m['brier']:.4f} | {m['mean_pred']:.3f} | {m['goal_rate']:.3f} |")
    lines += ["", "## Calibration (test set)", "", "| Source | Bin | Shots | Mean predicted | Observed |",
              "|---|---:|---:|---:|---:|"]
    lines += [f"| {c.source} | {c.bin} | {c.shots} | {c.mean_predicted:.3f} | {c.observed_rate:.3f} |"
              for c in sorted(cal_rows, key=lambda c: (c.source, c.bin))]
    lines += ["", "## Top features", "", "| Feature | Importance / coefficient |", "|---|---:|"]
    lines += [f"| {f['feature']} | {f['importance']:.4f} |" for f in r["feature_importance"][:12]]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--leagues", nargs="+", default=config.DEFAULT_LEAGUES)
    p.add_argument("--silver", default=str(config.SILVER))
    p.add_argument("--gold", default=str(config.GOLD))
    p.add_argument("--reports", default=str(config.REPORTS))
    p.add_argument("--models", default=str(config.PROCESSED / "models"))
    p.add_argument("--quick", action="store_true", help="one grid point per model (smoke test)")
    p.add_argument("--log-level", default="INFO")
    return p.parse_args(argv)


def main(argv=None) -> int:
    a = parse_args(argv)
    setup_logging(a.log_level)
    r = run(config.resolve_leagues(a.leagues), Path(a.silver), Path(a.gold), Path(a.reports), Path(a.models),
            quick=a.quick)
    logger.info("Best model: %s", r["best_model"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
