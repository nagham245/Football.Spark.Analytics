"""Stage 1 - Ingestion: StatsBomb raw JSON -> bronze Parquet, natively in Spark.

Replaces the original statsbombpy -> pandas -> Spark route (kept in
src/ingestion.py as the documented baseline). Here Spark reads the raw JSON
files itself, in parallel, so no event data passes through pandas or the
driver.

What it does, per selected league:
  * matches:  data/raw/matches/<comp>_<season>.json  -> bronze/matches
  * events:   data/raw/events/<match_id>.json        -> bronze/events
  * lineups:  data/raw/lineups/<match_id>.json       -> bronze/lineups
Each table keeps the full nested StatsBomb structure (lossless), uses an
explicit stored schema (src/schemas), gets match_id from the file name, plus
competition_id / season_id / league columns, and is partitioned by
competition_id and season_id. A schema-drift check reports any field found in
the raw files that the stored schema does not contain.

Run (after scripts/download_statsbomb.py):
    python src/bronze.py --leagues PL
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

import config  # noqa: E402
from utils import get_spark, load_schema, setup_logging  # noqa: E402

logger = logging.getLogger("bronze")

MATCH_ID_FROM_FILE = r"(\d+)\.json$"


def match_id_from_path(col: str = "_source_file"):
    """match_id parsed from a file path like .../events/3754217.json."""
    return F.regexp_extract(F.col(col), MATCH_ID_FROM_FILE, 1).cast("long")


def _paths(raw: Path, kind: str, match_ids: list[int]) -> list[str]:
    return [str(raw / kind / f"{m}.json") for m in match_ids]


def read_matches(spark: SparkSession, raw: Path, leagues: list[config.League]) -> DataFrame:
    files = [str(raw / "matches" / f"{lg.competition_id}_{lg.season_id}.json") for lg in leagues]
    missing = [f for f in files if not Path(f).exists()]
    if missing:
        raise FileNotFoundError(f"Missing matches file(s): {missing}. Run scripts/download_statsbomb.py first.")
    df = (spark.read.schema(load_schema("matches")).option("multiLine", True).json(files)
          .withColumn("competition_id", F.col("competition.competition_id"))
          .withColumn("season_id", F.col("season.season_id")))
    names = F.create_map(*[x for lg in leagues for x in (F.lit(lg.competition_id), F.lit(lg.name))])
    return df.withColumn("league", names[F.col("competition_id")])


def read_per_match(spark: SparkSession, raw: Path, kind: str, match_keys: DataFrame) -> DataFrame:
    """Read events or lineups for the selected matches and tag them with league keys.

    match_keys is the small (match_id, competition_id, season_id, league) table;
    it is broadcast to the join so the large event table is never shuffled.
    """
    ids = [r.match_id for r in match_keys.select("match_id").collect()]  # <= 1,517 ints
    files = [p for p in _paths(raw, kind, ids) if Path(p).exists()]
    if len(files) != len(ids):
        logger.warning("%s: %d of %d match files present", kind, len(files), len(ids))
    df = (spark.read.schema(load_schema(kind)).option("multiLine", True).json(files)
          .withColumn("_source_file", F.input_file_name())
          .withColumn("match_id", match_id_from_path())
          .drop("_source_file"))
    return df.join(F.broadcast(match_keys), "match_id", "inner")


def schema_drift(spark: SparkSession, files: list[str], stored: T.StructType, sample: int = 25) -> list[str]:
    """Field paths present in a sample of raw files but absent from the stored schema."""
    if not files:
        return []
    step = max(1, len(files) // sample)
    inferred = spark.read.option("multiLine", True).json(files[::step]).schema

    def leaves(dt, prefix=""):
        out = set()
        if isinstance(dt, T.StructType):
            for f in dt.fields:
                out |= leaves(f.dataType, f"{prefix}.{f.name}" if prefix else f.name)
        elif isinstance(dt, T.ArrayType):
            out |= leaves(dt.elementType, prefix + "[]")
        else:
            out.add(prefix)
        return out

    return sorted(leaves(inferred) - leaves(stored))


def write(df: DataFrame, path: Path, partition: bool = True) -> None:
    w = df.write.mode("overwrite")
    if partition:
        w = w.partitionBy("competition_id", "season_id")
    w.parquet(str(path))
    logger.info("Wrote %s", path)


def run(leagues: list[config.League], raw: Path = config.RAW, out: Path = config.BRONZE,
        spark: SparkSession | None = None) -> dict:
    spark = spark or get_spark("fsa-bronze")
    matches = read_matches(spark, raw, leagues)
    keys = matches.select("match_id", "competition_id", "season_id", "league").cache()
    summary = {"leagues": [lg.name for lg in leagues], "matches": keys.count()}

    drift = {}
    for kind in ("events", "lineups"):
        ids = [r.match_id for r in keys.select("match_id").collect()]
        drift[kind] = schema_drift(spark, [p for p in _paths(raw, kind, ids) if Path(p).exists()],
                                   load_schema(kind))
        if drift[kind]:
            logger.warning("Schema drift in %s: %s", kind, drift[kind])
    summary["schema_drift"] = drift

    write(matches, out / "matches")
    for kind in ("events", "lineups"):
        df = read_per_match(spark, raw, kind, keys)
        if kind == "lineups":  # one tiny file per match -> a few partitions, not hundreds of files
            df = df.repartition("competition_id", "season_id")
        write(df, out / kind)
        summary[f"{kind}_rows"] = spark.read.parquet(str(out / kind)).where(
            F.col("competition_id").isin([lg.competition_id for lg in leagues])).count()
    keys.unpersist()
    return summary


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--leagues", nargs="+", default=config.DEFAULT_LEAGUES,
                   help=f"League codes {sorted(config.LEAGUES)} (default: PL)")
    p.add_argument("--raw", default=str(config.RAW))
    p.add_argument("--out", default=str(config.BRONZE))
    p.add_argument("--log-level", default="INFO")
    return p.parse_args(argv)


def main(argv=None) -> int:
    args = parse_args(argv)
    setup_logging(args.log_level)
    summary = run(config.resolve_leagues(args.leagues), Path(args.raw), Path(args.out))
    logger.info("Bronze summary: %s", json.dumps(summary))
    return 0


if __name__ == "__main__":
    sys.exit(main())
