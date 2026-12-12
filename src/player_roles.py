"""Stage 5 - Unsupervised learning: player roles with Spark MLlib KMeans.

Outfield players with at least --min-minutes minutes are described by per-90
action rates from the gold player_season table (shots, xG, key passes,
progressive passes, pressures, interceptions, ball recoveries, dribbles,
clearances, carries) plus pass completion. Features are standardised, KMeans is
fitted for k = 3..8 and k is chosen by the silhouette score (ClusteringEvaluator).
Each cluster is described by the features whose standardised centroid is
furthest above the average, so labels come from the data, not from names we chose.

Run:  python src/player_roles.py --leagues PL
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from pyspark.ml import Pipeline  # noqa: E402
from pyspark.ml.clustering import KMeans  # noqa: E402
from pyspark.ml.evaluation import ClusteringEvaluator  # noqa: E402
from pyspark.ml.feature import StandardScaler, VectorAssembler  # noqa: E402
from pyspark.sql import DataFrame  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

import config  # noqa: E402
from utils import get_spark, setup_logging  # noqa: E402

logger = logging.getLogger("player_roles")

FEATURES = ["shots_p90", "npxg_p90", "key_passes_p90", "progressive_passes_p90", "pressures_p90",
            "interceptions_p90", "ball_recoveries_p90", "dribbles_p90", "clearances_p90", "carries_p90",
            "pass_completion_pct"]


def prepare(player_season: DataFrame, min_minutes: float) -> DataFrame:
    """Outfield players with enough minutes; adds per-90 rates the gold table lacks."""
    per90 = F.col("minutes") / 90.0
    df = (player_season.where((F.col("minutes") >= min_minutes) & ~F.coalesce(F.col("position"), F.lit(""))
                              .contains("Goalkeeper"))
          .withColumn("clearances_p90", F.col("clearances") / per90)
          .withColumn("carries_p90", F.col("carries") / per90))
    return df.na.drop(subset=FEATURES)


def fit(df: DataFrame, ks=range(3, 9), seed: int = 42):
    """Fit scaler + KMeans for each k; return (best_k, best_model, scores)."""
    asm = VectorAssembler(inputCols=FEATURES, outputCol="raw")
    scaler = StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True)
    ev = ClusteringEvaluator(featuresCol="features", predictionCol="cluster", metricName="silhouette")
    df = df.cache()
    scores, models = {}, {}
    for k in ks:
        model = Pipeline(stages=[asm, scaler, KMeans(k=k, seed=seed, featuresCol="features",
                                                     predictionCol="cluster", maxIter=50)]).fit(df)
        scores[k] = ev.evaluate(model.transform(df))
        models[k] = model
        logger.info("k=%d silhouette=%.3f", k, scores[k])
    best = max(scores, key=scores.get)
    return best, models[best], scores


def describe(model, top: int = 3) -> list[dict]:
    """Label each cluster with the features furthest above average (z-scores)."""
    centers = model.stages[-1].clusterCenters()
    out = []
    for i, c in enumerate(centers):
        z = dict(zip(FEATURES, [float(v) for v in c]))
        hi = sorted(z, key=z.get, reverse=True)[:top]
        lo = sorted(z, key=z.get)[:2]
        out.append({"cluster": i, "label": "high " + ", ".join(h.replace("_p90", "") for h in hi),
                    "highest": hi, "lowest": lo, "centroid_z": z})
    return out


def run(leagues, gold: Path = config.GOLD, reports: Path = config.REPORTS, min_minutes: float = 900,
        spark=None) -> dict:
    spark = spark or get_spark("player_roles")
    tag = "_".join(lg.code for lg in leagues)
    ps = spark.read.parquet(str(gold / "player_season")).where(
        F.col("competition_id").isin([lg.competition_id for lg in leagues]))
    df = prepare(ps, min_minutes)
    n = df.count()
    best_k, model, scores = fit(df)
    clusters = describe(model)
    labels = spark.createDataFrame([(c["cluster"], c["label"]) for c in clusters], "cluster int, role string")
    out = (model.transform(df).join(F.broadcast(labels), "cluster")
           .select("competition_id", "league", "player_id", "player", "team", "position", "minutes", "cluster",
                   "role", *FEATURES))
    out.write.mode("overwrite").parquet(str(gold / f"player_roles_{tag}"))
    sizes = {r["cluster"]: r["count"] for r in out.groupBy("cluster").count().collect()}
    examples = {}
    for c in clusters:
        rows = (out.where(F.col("cluster") == c["cluster"]).orderBy(F.desc("minutes")).select("player").limit(5)
                .collect())
        c["players"] = sizes.get(c["cluster"], 0)
        examples[c["cluster"]] = [r.player for r in rows]
        c["examples"] = examples[c["cluster"]]
    report = {"model_tag": tag, "players": n, "min_minutes": min_minutes, "features": FEATURES,
              "silhouette_by_k": scores, "best_k": best_k, "clusters": clusters}
    rdir = reports / "model"
    rdir.mkdir(parents=True, exist_ok=True)
    (rdir / f"player_roles_{tag}.json").write_text(json.dumps(report, indent=1), encoding="utf-8")
    md = [f"# Player roles (KMeans): {tag}", "", f"{n} outfield players with {min_minutes:.0f}+ minutes. "
          f"Best k by silhouette: **{best_k}**.", "", "| k | Silhouette |", "|---:|---:|"]
    md += [f"| {k} | {s:.3f} |" for k, s in scores.items()]
    md += ["", "| Cluster | Players | Data-driven label | Most-played examples |", "|---:|---:|---|---|"]
    md += [f"| {c['cluster']} | {c['players']} | {c['label']} | {', '.join(c['examples'])} |" for c in clusters]
    (rdir / f"player_roles_{tag}.md").write_text("\n".join(md) + "\n", encoding="utf-8")
    return report


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--leagues", nargs="+", default=config.DEFAULT_LEAGUES)
    p.add_argument("--gold", default=str(config.GOLD))
    p.add_argument("--reports", default=str(config.REPORTS))
    p.add_argument("--min-minutes", type=float, default=900)
    p.add_argument("--log-level", default="INFO")
    return p.parse_args(argv)


def main(argv=None) -> int:
    a = parse_args(argv)
    setup_logging(a.log_level)
    r = run(config.resolve_leagues(a.leagues), Path(a.gold), Path(a.reports), a.min_minutes)
    logger.info("Best k=%d (silhouette %.3f)", r["best_k"], r["silhouette_by_k"][r["best_k"]])
    return 0


if __name__ == "__main__":
    sys.exit(main())
