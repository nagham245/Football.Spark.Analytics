# Data Pipeline Cheat Sheet — Nagham Hassan

## Flow (memorise this line)

```
download_statsbomb.py → bronze.py → clean.py → analytics.py → xg_model.py → player_roles.py → dashboard
   Raw JSON 4.3 GB  →  Bronze 592 MB  →  Silver 402 MB  →  Gold 4.9 MB
```

4 leagues, 2015/16: PL(2,27) · LL(11,27) · SA(12,27) · L1(7,27). That is 1,517 matches, 3,039 raw files and 5,321,459 events. Spark runs `local[*]`: no cluster, no HDFS.

## One line per file

| File | In → Out | Key functions (line) | Remember |
|---|---|---|---|
| `scripts/download_statsbomb.py` | GitHub → `data/raw/` JSON | `fetch` 43, `save` 64, `download_one` 73, `main` 81 | 8 threads, 6 retries, `.part` then rename, resumable |
| `src/config.py` | — | `LEAGUES` 34–37, `resolve_leagues` | Paths RAW/BRONZE/SILVER/GOLD; env var `FSA_DATA_DIR`; 120×80 pitch |
| `src/utils.py` | — | `get_spark` 15, `load_schema` 39, `setup_logging` 45 | shuffle.partitions=8, dynamic overwrite, UTC, Arrow, 4g |
| `src/bronze.py` | raw → `bronze/` | `match_id_from_path` 43, `read_per_match` 64, `schema_drift` 81, `write` 102, `run` 110 | Stored schema, `input_file_name` + `regexp_extract`, `F.broadcast`, partitionBy(comp, season) |
| `src/clean.py` | bronze → `silver/` + quality report | `dedupe_events` 71, `clean_events` 123, `build_shots` 160, `build_passes` 204, `build_player_minutes` 249, `quality_report` 315, `run` 443 | R1–R10, Window `row_number`, `explode`, `withField`, higher-order functions, 21 checks |
| `src/analytics.py` | silver → `gold/` (11 tables) | `league_table` 55, `team_match_stats` 76, `team_form` 103, `player_season` 187, `write_gold` 273, `run` 279 | Spark SQL `RANK() OVER`, `rowsBetween(-4,0)`, per-90, cache, saved plan |

## Cleaning rules (number = real count)

| Rule | What | Count | Rule | What | Count |
|---|---|---|---|---|---|
| R1 | Duplicate event ids dropped | **0** | R6 | Null pressure → false | **1,124,389** |
| R2 | Locations clipped to the pitch | **15** | R7 | System events flagged | **20,393** |
| R3 | Negative duration → null | **5** | R8 | Shots with no freeze frame | **354** (penalties) |
| R4 | Null pass outcome → Complete | **1,136,687** | R9 | Score mismatches | **0** |
| R5 | "Unknown" outcome kept | **9,620** | R10 | Team names standardised | **33,947** (L1) |

Tables built: shots 37,888 · passes 1,481,813 · matches 380/380/380/377 · player_minutes 57,665. Events go from 46 columns in Bronze to 28 in Silver.

## Benchmarks (PL only, best of 3)

| JSON vs Parquet read | Broadcast vs sort-merge join | No cache vs cache |
|---|---|---|
| 3.16 s → **0.43 s** | 0.60 s → **0.44 s** | 0.90 s → **0.43 s** |

## Terms

| ✅ Used | 🔶 Indirect | ❌ Not used |
|---|---|---|
| JSON, Parquet, DataFrame, SQL, Spark, PySpark, ML, Partition, Transformation, Action, Lazy Evaluation | API (plain HTTP), ETL (concept), EDA (Nour), JVM (under the hood), DAG (plans), Shuffle (reduced) | RDD (not direct), HDFS (local disk), UDF (on purpose), CSV (legacy only) |

**Lazy evaluation:** transformations (filter, select, join) only build the DAG. An action (write, count) runs it.

## 12 defense answers in one line each

1. **Collection:** StatsBomb JSON, 4 leagues, 1,517 matches, 4.3 GB, with a resumable 8-thread downloader.
2. **Cleaning:** 10 documented rules, each counted in the quality report.
3. **Missing values:** filled by meaning (StatsBomb conventions), not dropped. 37,460 null locations kept and reported.
4. **Duplicates:** Window `row_number` on the event id; 0 found.
5. **Quality:** 21 checks per league; 0 score mismatches after the team-name fix (there were 14 before).
6. **DataFrames:** DataFrame API only, no UDFs, so Catalyst optimises everything.
7. **Filtering:** early filter on `competition_id` gives partition pruning (`PartitionFilters` appear in the plan).
8. **Aggregations:** Gold = groupBy + Window (rank, 5-match form).
9. **Joins:** broadcasting the small table means no shuffle (0.44 vs 0.60 s).
10. **Spark SQL:** `league_table` with `RANK() OVER (PARTITION BY competition_id …)`.
11. **Parquet:** columnar and compressed, about 7× faster than JSON; 4.3 GB → 592 MB.
12. **Partitioning:** partitionBy league (and season) on write, shuffle.partitions = 8, dynamic overwrite.

## Say honestly if asked

- Streaming: unit-tested only, **not run** in the final pipeline.
- No HDFS and no cluster.
- The final pipeline has not been verified on Windows.
- Crests are missing (that is the 1 skipped test).
- The downloader comment is stale.
- Legacy files are not in the final run.
- Benchmarks cover PL only.

Evidence that it ran: the quality report stamp "2026-12-12 13:52 UTC", the Parquet timestamps (Bronze 13:48, Silver 13:52, Gold 13:53), and `reports/spark_plans/shots_x_matches_join.txt`.
