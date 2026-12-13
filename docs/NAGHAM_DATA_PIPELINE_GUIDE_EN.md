# Data Pipeline Study Guide — Nagham Hassan

**Role:** Data Preprocessing & Spark Data Processing
**Goal:** understand every file on the data path, memorise the key functions, answer defense questions.
**Rule:** every number below is taken from the project's own outputs (`reports/`, `data/processed/`). Nothing is invented.

---

## 0. The big picture in 30 seconds

> Raw JSON (StatsBomb) → **Bronze** (Parquet, fixed schema) → **Silver** (clean data, 10 rules) → **Gold** (analysis tables) → **Models** (xG + Player Roles) → **Dashboard** (Streamlit)

Real run order (from `scripts/run_windows.ps1`):

```
download_statsbomb.py → bronze.py → clean.py → analytics.py → xg_model.py → player_roles.py → streamlit run dashboard/app.py
```

- Spark runs **local[*]**, which means one machine using all of its cores. There is no cluster and no HDFS.
- Leagues are PL (2,27), LL (11,27), SA (12,27) and L1 (7,27), given as `competition_id, season_id`. The season is 2015/16.

---

## 1. Data journey

```
┌──────────┐   ┌──────────┐   ┌──────────┐   ┌──────────┐   ┌──────────┐   ┌───────────┐
│   RAW    │──▶│  BRONZE  │──▶│  SILVER  │──▶│   GOLD   │──▶│  MODELS  │──▶│ DASHBOARD │
│ JSON     │   │ Parquet  │   │ Parquet  │   │ Parquet  │   │ Spark ML │   │ Streamlit │
│ 4.3 GB   │   │ 592 MB   │   │ 402 MB   │   │ 4.9 MB   │   │          │   │           │
└──────────┘   └──────────┘   └──────────┘   └──────────┘   └──────────┘   └───────────┘
 download_      bronze.py      clean.py       analytics.py   xg_model.py    dashboard/
 statsbomb.py                                                player_roles.py app.py
```

| Stage | What it does | What changes in the data |
|---|---|---|
| **Raw** | Download JSON from StatsBomb's GitHub | 3,039 files: competitions.json, 4 matches files, 1,517 events and 1,517 lineups |
| **Bronze** | Read JSON with stored schemas, write Parquet | Same content, plus `match_id`, `competition_id` and `season_id`. Storage becomes columnar and partitioned. Events have 46 columns |
| **Silver** | Apply cleaning rules R1–R10, build purpose tables | Events drop to 28 columns. New tables: shots (37,888), passes (1,481,813), matches, player_minutes (57,665) |
| **Gold** | Aggregations, window functions, SQL | Millions of rows become small tables: league_table (80 rows), team_match_stats (3,034), player_season (2,681) … |
| **Models** | Train xG and cluster player roles | Adds predictions, calibration and player_roles to Gold. The fitted model goes to `data/processed/models/` |
| **Dashboard** | Reads Gold only | No data changes; display only |

---

## 2. File by file

### 2.1 `scripts/download_statsbomb.py` — Data Collection

- **Purpose:** download StatsBomb open data for the chosen leagues.
- **Input:** league codes (`--leagues PL LL SA L1`).
- **Output:** JSON files in `data/raw/`.

| Function | Line | What it does |
|---|---|---|
| `fetch` | 43 | GET one URL with up to 6 retries and a 120 s timeout |
| `save` | 64 | Write to a `.part` file, then rename it, so an interrupted download never leaves a half-written file |
| `download_one` | 73 | Download one file if it is missing |
| `main` | 81 | Download competitions, then matches, then events and lineups per match with 8 threads (`ThreadPoolExecutor`) |

- **Key point:** the downloader is **resumable**. Re-running it continues where it stopped.
- **Constants:** `BASE` (raw.githubusercontent.com/statsbomb/open-data) and `LEAGUE_SEASONS`.
- **Link:** this is the first step, and it hands `data/raw/` to `bronze.py`.
- ⚠️ The header comment says "415 matches → 830 files, ~1.2 GB". That is outdated: the real numbers are 1,517 matches and 4.3 GB. It was not edited.

### 2.2 `src/config.py` — Configuration

- **Purpose:** one place for paths, leagues and constants.
- **Input/Output:** no data. Every module imports it.
- **Contents:**
  - Paths: `RAW`, `BRONZE`, `SILVER`, `GOLD`, `REPORTS` and `SCHEMAS`. The data folder can be overridden with the env var `FSA_DATA_DIR`.
  - The `League` dataclass and `LEAGUES` (lines 34–37) hold the code, name, competition_id and season_id. `DEFAULT_LEAGUES = ["PL"]`.
  - Pitch constants (lines 42–44): StatsBomb uses a 120×80 pitch.
  - `resolve_leagues` turns codes into League objects and raises `ValueError` on an unknown code.
- **Link:** used by every module.

### 2.3 `src/utils.py` — Shared helpers

| Function | Line | What it does |
|---|---|---|
| `get_spark` | 15 | Build the SparkSession with project settings |
| `load_schema` | 39 | Load `src/schemas/*.json` into a `StructType` |
| `setup_logging` | 45 | Uniform logging |

**`get_spark` settings (memorise):**
- `local[*]`
- `spark.sql.shuffle.partitions = 8` (the default of 200 is too many for one machine)
- `partitionOverwriteMode = dynamic`, so rewriting one league doesn't delete the others
- UTC timezone
- Arrow enabled, for faster conversion to pandas in the dashboard
- Driver memory of 4g

### 2.4 `src/schemas/*.json`

`events_schema.json`, `lineups_schema.json` and `matches_schema.json` are stored schemas, so Spark skips schema inference. That is faster and stable, and it lets us detect schema drift.

### 2.5 `src/bronze.py` — Bronze layer

- **Purpose:** turn raw JSON into organised Parquet.
- **Input:** `data/raw/`.
- **Output:** `data/processed/bronze/{events, lineups, matches}`, written with `partitionBy(competition_id, season_id)`.

| Function | Line | What it does |
|---|---|---|
| `match_id_from_path` | 43 | Get match_id from the file name using `input_file_name()` + `regexp_extract` |
| `_paths` | 48 | List the files for the selected leagues |
| `read_matches` | 52 | Read the matches files with their schema |
| `read_per_match` | 64 | Read events or lineups, add match_id, and join a small keys table (1,517 rows) with `F.broadcast` |
| `schema_drift` | 81 | Compare the columns in the files with the stored schema |
| `write` | 102 | Write partitioned Parquet |
| `run` | 110 | Run all of the above |

- **Code to remember:** `F.broadcast(keys)` sends the small table to every executor, so the join needs no shuffle.
- **Link:** reads from the downloader and feeds `clean.py`.

### 2.6 `src/clean.py` — Silver layer (the core of your role)

- **Purpose:** clean and standardise the data, build the Silver tables, and write the quality report.
- **Input:** Bronze.
- **Output:** `silver/{events, shots, passes, matches, player_minutes}` and `reports/data_quality_PL_LL_SA_L1.md`.

**Cleaning rules R1–R10.** The rules are in the docstring at lines 12–24; the counts come from the quality report.

| Rule | What it does | Real count |
|---|---|---|
| R1 | Drop duplicate event ids (Window + `row_number`) | 0 duplicates |
| R2 | Clip locations outside the 120×80 pitch (`_clip`) | 15 |
| R3 | Set negative durations to null | 5 |
| R4 | A null pass outcome becomes "Complete" (StatsBomb convention) | 1,136,687 |
| R5 | Passes with an "Unknown" outcome are kept but excluded from completion rate | 9,620 |
| R6 | Null `under_pressure` / `counterpress` becomes false | 1,124,389 |
| R7 | Events without a player (system events) are flagged `is_system_event` and excluded from player tables | 20,393 |
| R8 | Shots without a freeze frame are kept, with null features | 354, all penalties |
| R9 | The score from events must match the official score | 0 mismatches |
| R10 | One canonical name per team | 33,947 rows (all in L1) |

Note on R10: before the fix, the two spellings caused 14 R9 mismatches. After standardisation there are 0.

**Key functions:**

| Function | Line | What it does |
|---|---|---|
| `_clip` | 51 | Bound a value between min and max, with a null guard |
| `clock_to_minutes` | 59 | Convert "MM:SS" to minutes |
| `dedupe_events` | 71 | R1, with Window `row_number` |
| `canonical_team_names` / `standardise_team_names` | 84 / 107 | R10 |
| `clean_events` | 123 | Apply R2–R7 to events |
| `_in_cone_expr` | 148 | Count defenders in the triangle between ball and goal |
| `build_shots` | 160 | Shots table, with freeze-frame features built from higher-order functions (`filter`, `transform`, `size`) |
| `build_passes` | 204 | Passes table |
| `build_matches` | 235 | Matches table |
| `build_player_minutes` | 249 | Minutes per player per match, from lineups via `explode` |
| `score_mismatches` | 299 | R9 |
| `quality_report` | 315 | 21 checks per league in one aggregation (`_by_league`) |
| `missing_values` | 392 | Null counts on key columns |
| `write_report` / `run` | 408 / 443 | Write the report and run everything |

- **Spark features used:** Window functions, `withField` (edit a struct), `explode` / `explode_outer`, higher-order functions, and one-pass conditional aggregation.
- **Link:** reads Bronze and feeds `analytics.py` and `xg_model.py`.

### 2.7 `src/analytics.py` — Gold layer

- **Purpose:** turn Silver into analysis-ready tables.
- **Input:** Silver (events, shots, passes, matches, player_minutes).
- **Output:** 11 tables in `gold/`, written with `partitionBy(competition_id)`, plus `reports/spark_plans/`.

| Function | Line | Output |
|---|---|---|
| `_sum_if` | 34 | Helper for `sum(when(cond, 1))` |
| `team_match_rows` | 39 | Each match becomes two rows (home and away) |
| `league_table` | 55 | Standings in **Spark SQL** with `RANK() OVER (PARTITION BY competition_id …)` |
| `team_match_stats` | 76 | Per-team, per-match stats (joins shots, passes and events) |
| `team_form` | 103 | Last-5-match form with Window `rowsBetween(-4, 0)` |
| `team_season` | 119 | Season summary per team |
| `home_away` | 133 | Home vs away performance |
| `league_comparison` | 154 | Comparison across leagues |
| `player_season` | 187 | Per-90 player stats |
| `goal_timing` | 226 | Goals by minute |
| `shot_zones` / `shots_map` | 239 / 249 | Shot zones and shot map |
| `pass_network` | 257 | Pass network |
| `write_gold` / `run` | 273 / 279 | Writing and orchestration. `run` caches events and stats and saves the executed plan |

- **Link:** reads Silver and feeds `player_roles.py` and the dashboard.

### 2.8 Models (not your part, but know the link)

- `src/xg_model.py` reads `silver/shots` (line 142), trains Spark ML models, and writes `models/xg_*` plus Gold predictions and calibration.
- `src/player_roles.py` reads `gold/player_season` (line 84), clusters the players, and writes `gold/player_roles_*`.

### 2.9 Dashboard

`dashboard/gold_data.py` (`read_gold`, line 26) reads Gold only. `dashboard/app.py` displays it, with caching.

### 2.10 Legacy files (not part of the final run)

`src/ingestion.py`, `transformations.py`, `streaming.py` and `ml_pipeline.py` belong to the first baseline (statsbombpy → pandas → Spark). They are **not in `run_windows.ps1`** and are covered by unit tests only. If you're asked about them: "That was the first version; the final pipeline is Bronze/Silver/Gold."

---

## 3. Terms

**Status:** ✅ used in the code • 🔶 implicit or indirect • ❌ not used (mentioned only to explain)

| Term | Stands for | Meaning | In this project |
|---|---|---|---|
| API | Application Programming Interface | How one program talks to another | 🔶 We use plain HTTP on GitHub raw files, not a formal API |
| JSON | JavaScript Object Notation | Key/value text; the raw data format | ✅ Raw |
| CSV | Comma-Separated Values | Plain-text table | ❌ Not on the final path (mentioned only in legacy `ingestion.py`) |
| Parquet | — | Compressed columnar storage that reads only the needed columns | ✅ Bronze, Silver and Gold |
| DataFrame (DF) | — | Distributed table with a schema | ✅ Everywhere |
| SQL | Structured Query Language | Query language for tables | ✅ `league_table` |
| Spark | Apache Spark | Distributed data-processing engine | ✅ |
| PySpark | — | Python API for Spark | ✅ (4.0.5) |
| JVM | Java Virtual Machine | Spark runs on the JVM, and Python talks to it | 🔶 Under the hood (`_jdf` in analytics) |
| ETL | Extract, Transform, Load | Pull, transform, store | 🔶 The word isn't in the code, but the pipeline is ETL |
| EDA | Exploratory Data Analysis | Explore the data before modelling | 🔶 Nour's part; Gold and the dashboard support it |
| ML | Machine Learning | — | ✅ xG and clustering (Seif's part) |
| RDD | Resilient Distributed Dataset | The older layer under DataFrames | ❌ Not used directly |
| HDFS | Hadoop Distributed File System | Distributed file system | ❌ We use the local filesystem |
| UDF | User-Defined Function | Python function inside Spark (slow) | ❌ Not used, **on purpose**: we use built-in and higher-order functions instead |
| DAG | Directed Acyclic Graph | The execution plan Spark builds | 🔶 Visible in `reports/spark_plans/` |
| Shuffle | — | Moving data between partitions (expensive) | 🔶 Reduced with broadcast joins and shuffle.partitions = 8 |
| Partition | — | A chunk of data processed independently | ✅ `partitionBy` on write |
| Transformation | — | Builds the plan only (filter, select, join) | ✅ |
| Action | — | Triggers execution (write, count, collect) | ✅ |
| Lazy Evaluation | — | Spark runs nothing until an action is called | ✅ Core Spark behaviour |

---

## 4. Defense points

**1. Data Collection**
> We download StatsBomb open data (JSON) for 4 leagues in 2015/16: 1,517 matches, 3,039 files and 4.3 GB. The downloader uses 8 threads, retries, and atomic `.part` writes, so it is resumable.

**2. Data Cleaning**
> Cleaning happens in `clean.py` with 10 documented rules (R1–R10). Every rule is counted in a data quality report.

**3. Missing Values**
> We handle nulls by meaning instead of dropping rows. A null pass outcome becomes Complete, following the StatsBomb convention (1,136,687 rows). "Unknown" outcomes (9,620) are kept but excluded from completion rate, and a null under_pressure becomes false. Null locations (37,460) are kept and reported.

**4. Duplicates**
> R1 removes duplicate event ids with a Window + `row_number`. The report found 0 duplicate events, 0 duplicate matches and 0 duplicate lineups. The check stays in the code to protect against future data changes.

**5. Data Quality**
> `quality_report` runs 21 checks per league in one aggregation pass. The key result: after team-name standardisation, there are 0 score mismatches between the events and the official results.

**6. Spark DataFrames**
> All processing uses the DataFrame API with fixed schemas. There are no UDFs and no direct RDD use, so the Catalyst optimizer can optimise the whole plan.

**7. Filtering**
> We filter by `competition_id` early. Because the data is partitioned by that column, Spark reads only the needed folders (partition pruning). The saved plan shows `PartitionFilters` and `PushedFilters`.

**8. Aggregations**
> The Gold tables are aggregations: the league table, team stats, per-90 player stats and goal timing. Window functions provide the rank and the 5-match form.

**9. Joins**
> Bronze joins events to a small keys table with a broadcast join. Benchmark on PL: broadcast 0.44 s vs sort-merge 0.60 s.

**10. Spark SQL**
> `league_table` is written in Spark SQL with `RANK() OVER (PARTITION BY competition_id ORDER BY points …)`. This shows that the project uses both the DataFrame API and SQL.

**11. Parquet**
> Parquet is columnar and compressed. Benchmark on PL: reading JSON took 3.16 s vs 0.43 s for Parquet. Size dropped from 4.3 GB raw to 592 MB in Bronze.

**12. Partitioning**
> Bronze and Silver use `partitionBy(competition_id, season_id)`, and Gold uses `partitionBy(competition_id)`. `shuffle.partitions = 8` fits a local machine, and dynamic overwrite lets us rewrite one league safely.

Benchmark note: all benchmarks are on PL only (380 matches), best of 3, from `reports/benchmarks.md`.

---

## 5. What is verified as actually run

| Evidence | Source |
|---|---|
| 3,039 raw files (4.3 GB) | `data/raw/` |
| Bronze written 2026-12-12 13:48, Silver at 13:52, Gold at 13:53 | Parquet file timestamps |
| Quality report: "Generated by src/clean.py on 2026-12-12 13:52 UTC" | `reports/data_quality_PL_LL_SA_L1.md` |
| A real executed plan with BroadcastHashJoin and PartitionFilters | `reports/spark_plans/shots_x_matches_join.txt` |
| Benchmarks (JSON vs Parquet, broadcast, cache) | `reports/benchmarks.md` |
| Models trained and reported | `reports/xg_metrics_*`, `player_roles_*`, `data/processed/models/` |
| Tests: 118 passed, 1 skipped | pytest, plus CI on PR 4 |

---

## 6. Missing or unverified (say it honestly if asked)

1. **Streaming** (`streaming.py`) is unit-tested only and was **not run** in the final pipeline.
2. **No HDFS and no cluster:** everything runs `local[*]` on one machine.
3. **Windows:** I have not verified the final pipeline on Windows. Only the baseline was run on Windows (Ahmed's commit ea49367).
4. **Club crests** are missing; the skipped test is the crest test.
5. **The downloader comment is stale** (415 matches / 1.2 GB).
6. **Legacy files** (ingestion, transformations, streaming, ml_pipeline) exist but are not part of the final run.
7. **Benchmarks** cover PL only, not all four leagues.

---

## 7. Honesty note

According to the Git history, `bronze.py` and `clean.py` were committed under the author "Claude", and `utils.py` came from the initial commit. Your assigned team role is Data Preprocessing & Spark Data Processing. That makes you responsible for explaining and defending this part; you don't need to claim you wrote every line.
