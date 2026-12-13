# 1. Role, responsibilities and verified contributions

**Name:** Nagham Hassan
**Assigned role:** Data Preprocessing & Spark Data Processing

## 1.1 What this role covers

In the presentation and the defense you are responsible for everything between the raw files and the analysis-ready tables:

| Area | What you must be able to explain | Main code |
|---|---|---|
| The raw dataset | where the data comes from, what is inside one file, how big it is | `scripts/download_statsbomb.py`, `data/raw/` |
| Spark session | how Spark is started and configured on a laptop | `src/utils.py` → `get_spark` |
| Bronze layer | reading 3,038 JSON files natively in Spark, stored schemas, broadcast join, partitioned Parquet, schema drift | `src/bronze.py` |
| Silver layer | cleaning rules R1–R10, flattening, shots, passes, matches, player minutes | `src/clean.py` |
| Data quality | missing values, duplicates, invalid records, validation, the quality report | `src/clean.py` → `quality_report`, `missing_values`; `reports/data_quality_PL_LL_SA_L1.md` |
| Spark processing for gold | filtering, joins, group-by aggregations, window functions and Spark SQL that turn silver into gold | `src/analytics.py` (team-level and player-level functions) |
| Tests that prove it | what each preprocessing test checks | `tests/test_bronze.py`, `tests/test_clean.py` |

The machine-learning models (xG, KMeans), the EDA findings and the dashboard belong to your team-mates. You should know how your tables feed them (one sentence each), but you do not need to defend their internals.

## 1.2 Assigned role versus verified code contributions

Your instructions asked for this distinction, so here is exactly what the Git history shows (checked with `git log` on 13 Dec 2026):

| Evidence | What it shows |
|---|---|
| Commits authored by **Nagham Hassan** | 3 commits: the merges of pull requests #1, #2 and #3 (12 Dec 2026). They contain no code written by hand in those commits; merging means you reviewed and accepted the work into the main line. |
| `src/bronze.py` | Created in commit `34e5373` (12 Dec 2026), author name **Claude** (an AI coding assistant), on the branch `project-thread-5zythg`, which reached the main line through the pull requests you merged. |
| `src/clean.py` | Created in `bbdef6b`, changed in `b27fa5c` (R10) and `7ec5724` (per-league report, missing values, nulls kept null); all authored by **Claude**, merged through your pull requests. |
| `src/utils.py` | Created in the repository's initial commit (`c00daac`, Senaye Weldebrehan), comments added by Ahmed Hesham (`b7f529d`), last changed in `34e5373` (Claude). |
| `src/ingestion.py`, `src/transformations.py` | The original baseline pipeline from the initial commit. Kept for comparison; not used by the final pipeline. |

**What this means for the defense.** Present yourself as the team member responsible for the preprocessing and Spark data processing stage: you understand it, you can run it, you merged it, and you can defend every decision in it. Do **not** say "I wrote every line of `clean.py`" unless you have evidence outside Git (for example your own notes or earlier drafts). If the professor asks how the code was produced, answer honestly according to your course's rules on AI assistance. A safe sentence: *"This stage was my responsibility. The code was developed with an AI coding assistant on my branch; I reviewed it, merged it, and I can explain every function and every number it produces."*

# 2. The original dataset

## 2.1 Source

**StatsBomb Open Data** (github.com/statsbomb/open-data), free for non-commercial research with attribution. We use the 2015/16 season (`season_id = 27`) of four leagues, defined in `src/config.py` (lines 34–37):

| Code | League | competition_id | Matches | Events |
|---|---|---:|---:|---:|
| PL | Premier League | 2 | 380 | 1,313,773 |
| LL | La Liga | 11 | 380 | 1,295,354 |
| SA | Serie A | 12 | 380 | 1,353,739 |
| L1 | Ligue 1 | 7 | **377** | 1,358,593 |
| | **Total** | | **1,517** | **5,321,459** |

Ligue 1 has 377 instead of 380 matches because StatsBomb did not publish three of them. This is a property of the source, not a cleaning loss.

## 2.2 What the raw files look like

`scripts/download_statsbomb.py` downloads (standard library only, no API key):

* `data/raw/matches/<competition_id>_27.json`: 4 files, one per league, each a JSON array of matches (teams, score, date, stadium, referee);
* `data/raw/events/<match_id>.json`: 1,517 files, one per match, each a JSON array of about 3,500 events;
* `data/raw/lineups/<match_id>.json`: 1,517 files, the two team sheets with each player's position spells.

Total: 4 + 1,517 × 2 = **3,038 files, 4.3 GB** (`du -sh data/raw`).

One event is a **nested** JSON object: common fields (`id`, `index`, `period`, `minute`, `second`, `type`, `team`, `player`, `location` = [x, y]) plus a type-specific block, e.g. `pass` (recipient, end location, outcome, height) or `shot` (outcome, `statsbomb_xg`, body part, and `freeze_frame`, an array with the position of every visible player at the moment of the shot). The pitch is 120 × 80 units; the attacking goal is at x = 120, y = 36–44 (`config.py`, lines 42–44).

**Simple explanation for the professor:** *"Each match is one JSON file with about 3,500 events. Each event says who did what, where and when, with extra nested details depending on the event type. Across four leagues that is 5.3 million nested records in 3,038 files."*

# 3. The medallion pipeline: Raw, Bronze, Silver, Gold

## 3.1 The idea in simple terms

A **medallion architecture** stores data in layers of increasing quality. Each layer is written to disk, so any stage can be re-run without repeating the earlier ones, and every number can be traced back.

| Layer | Folder | Size | What it is | Written by |
|---|---|---:|---|---|
| Raw | `data/raw` | 4.3 GB | JSON exactly as downloaded, never modified | `scripts/download_statsbomb.py` |
| Bronze | `data/processed/bronze` | 592 MB | lossless Parquet copy, same nested structure, plus league keys | `src/bronze.py` |
| Silver | `data/processed/silver` | 402 MB | cleaned, flat, typed tables: events, shots, passes, matches, player_minutes | `src/clean.py` |
| Gold | `data/processed/gold` | 4.9 MB | small summary tables for EDA, ML and the dashboard | `src/analytics.py` |

**Why we used it:** the raw JSON is slow to read and awkward to query; analysis needs flat, clean tables; and a defense needs traceability ("where does this number come from?"). Separating the layers gives all three.

**What happens to the size:** 4.3 GB of JSON → 592 MB of compressed columnar Parquet (same information) → 402 MB of cleaned tables → 4.9 MB of answers. That shrinking is the reason Spark is needed only at the start and the dashboard can use pandas.

## 3.2 Bronze: what happens

`python src/bronze.py --leagues PL LL SA L1`

1. Read the 4 matches files with a stored schema; add `competition_id`, `season_id` and the league name.
2. Build a small keys table (`match_id, competition_id, season_id, league`, 1,517 rows) and `cache()` it.
3. Check **schema drift**: infer the schema of a sample of raw files and report any field the stored schema does not have.
4. Read all event and lineup files with stored schemas, take `match_id` from each file name, and attach the league keys with a **broadcast join**.
5. Write Parquet partitioned by `competition_id` and `season_id`.

Result: bronze/matches 1,517 rows; bronze/events 5,321,459 rows (46 columns, still nested); bronze/lineups 3,034 rows (two team sheets per match).

## 3.3 Silver: what happens

`python src/clean.py --leagues PL LL SA L1`

1. Read bronze filtered to the selected leagues and season 27 (partition pruning).
2. Build one canonical team name per team id and standardise names (R10).
3. Remove duplicate event ids (R1).
4. Build five flat tables: `events` (28 columns, R2, R3, R6, R7), `shots` (geometry and freeze-frame features, R8), `passes` (R4, R5), `matches` (result column), `player_minutes` (from lineups).
5. Write each table as Parquet partitioned by competition and season.
6. Re-read silver and produce the quality report and missing-values report (R9 and every count).

Result: events 5,321,459; shots 37,888; passes 1,481,813; matches 1,517; player_minutes 57,665.

## 3.4 Gold: what happens

`python src/analytics.py --leagues PL LL SA L1` reads the silver tables, filters, joins and aggregates them into small tables such as `league_table` (80 rows, one per team), `team_match_stats` and `team_form` (3,034 rows, one per team per match) and `player_season` (2,681 rows). Each gold table is written partitioned by `competition_id` (`write_gold`, `analytics.py` line 273). Section 8 explains the Spark operations involved.

# 4. The cleaning rules R1–R10 in detail

All ten rules are listed in the docstring of `src/clean.py` (lines 12–24) and each one is counted in the quality report. Counts below are from `reports/data_quality_PL_LL_SA_L1.md` (PL / LL / SA / L1).

## R1: Duplicate event ids

* **Problem:** the same event (same `id`) appearing twice would double-count passes, shots or goals.
* **Decision:** keep one row per id, the first by `match_id`, `index`.
* **Code:** `duplicate_ids` (line 66) and `dedupe_events` (line 71). `duplicate_ids` groups only the `id` column and keeps ids with count > 1. If there are none, `dedupe_events` returns the input unchanged; otherwise it numbers the copies with `row_number()` over a window partitioned by `id` and keeps number 1.
* **Why written this way:** a window over 5.3 million full nested rows is expensive. Checking first with a one-column group-by is cheap, so the expensive step only runs when needed.
* **Result:** 0 / 0 / 0 / 0 duplicates. The rule is still needed: it proves there are none and protects against a bad future download. It is tested in `test_duplicates_dropped`.
* **Say:** *"We check for duplicate event ids with a cheap group-by on the id column; only if one exists do we run the window function. In our data there were zero."*

## R2: Location outside the pitch

* **Problem:** a few events have coordinates outside 0–120 × 0–80, which would put points off the drawn pitch and distort distances.
* **Decision:** clip to the boundary and set a flag `flag_location_clipped`; **missing locations stay null**.
* **Code:** `_clip` (line 51) and `clean_events` (line 123). `_clip` uses `least(greatest(c, lo), hi)` wrapped in `when(c.isNull(), null)`.
* **The bug this prevents:** Spark's `greatest` and `least` skip nulls, so without the guard a missing location would silently become 0 (the corner flag). Tested in `test_missing_location_stays_null`.
* **Result:** 3 / 9 / 1 / 2 = 15 events clipped. 37,460 events have no location at all (non-spatial types such as substitutions); they are kept.

## R3: Negative duration

* **Problem:** a duration below zero is physically impossible.
* **Decision:** set to null and flag `flag_negative_duration`.
* **Code:** `clean_events`: `F.when(F.col("duration") < 0, None).otherwise(F.col("duration"))`.
* **Result:** 2 / 2 / 0 / 1 = 5 events. Tested in `test_negative_duration_becomes_null`.

## R4: Pass outcome null means Complete

* **Problem:** in StatsBomb data a completed pass has *no* outcome field; only failures have one (Incomplete, Out, Pass Offside, Unknown). Treated naively, every completed pass would look like missing data.
* **Decision:** recode null to "Complete" (documented StatsBomb convention).
* **Code:** `build_passes` (line 204): `F.coalesce(F.col("pass.outcome.name"), F.lit("Complete"))`.
* **Result:** 1,136,687 of 1,481,813 passes are Complete after recoding. Tested in `test_null_pass_outcome_recoded_complete`.

## R5: Pass outcome "Unknown"

* **Problem:** 9,620 passes (1,961 / 2,465 / 2,699 / 2,495) have outcome "Unknown": we cannot say whether they succeeded.
* **Decision:** keep them (they still happened and count as passes) but exclude them from pass-completion percentage via `outcome_known`.
* **Code:** `build_passes`: `(outcome != "Unknown").alias("outcome_known")`; in gold, completion % = completed / known (`team_match_stats`, `player_season`).

## R6: under_pressure and counterpress null means false

* **Problem:** these boolean flags are only present when true.
* **Decision:** null → false with `F.coalesce("under_pressure", F.lit(False))`.
* **Result:** 1,124,389 events are under pressure; all others become false. Tested in `test_null_under_pressure_means_false_and_system_events_flagged`.

## R7: Events without a player (system events)

* **Problem:** events like Starting XI, Half Start or Half End have no player.
* **Decision:** keep them in `events` (they mark the match timeline) but flag `is_system_event = player is null` and exclude them from player and possession statistics.
* **Result:** 4,737 / 4,853 / 5,309 / 5,494 = 20,393 events.

## R8: Shots without a freeze frame

* **Problem:** 354 shots (73 / 81 / 117 / 83) have no freeze frame.
* **Finding:** all 354 are penalties (row R8b in the report), which StatsBomb records without one.
* **Decision:** keep the shot; freeze-frame features become null, not a wrong number.
* **Code:** `build_shots` (line 160). Spark's `size()` of a null array returns −1, so the code explicitly sets `opponents_in_cone` and `opponents_within_5y` to null when `has_freeze_frame` is false.

## R9: Score validation

* **Problem:** if events were missing or duplicated, the goals in the event stream would not match the official score.
* **Decision:** validation only; the count must be 0.
* **Code:** `score_mismatches` (line 299): goals = shots with `is_goal = 1` in periods 1–4 (penalty shoot-outs excluded) plus "Own Goal For" events (recorded for the team that benefits); grouped by match and team; joined to home and away teams of `matches`; mismatches kept.
* **Result:** 0 / 0 / 0 / 0. All 1,517 final scores are reproduced from the events. This is the strongest single proof that the cleaned data is complete.

## R10: One team, several names

* **Problem:** in Ligue 1 the same team id appears with two spellings (Marseille and Caen), which would split one club into two in every group-by.
* **Decision:** one canonical name per team id, taken from the matches file.
* **Code:** `canonical_team_names` (line 84) builds the id → name map from home and away sides; `standardise_team_names` (line 107) rewrites `team.name` and `possession_team.name` with a broadcast join, using `withField` to change one field inside the nested struct; `standardise_lineup_names` (line 118) does the same for lineups.
* **Result:** 0 / 0 / 0 / **33,947** event rows renamed, all in Ligue 1. Tested in `test_r10_team_names_standardised_by_id`.

# 5. Missing values, duplicates, invalid records and validation

## 5.1 Missing values

**Simple terms:** a missing value (null) is a field with no value. A null is not always an error.

**Our policy:** we never fill a value we do not know. Nulls are kept unless a rule says what they mean (R4, R6), and they are counted per column and per league by `missing_values` (line 392) for the columns in `MISSING_COLUMNS` (line 280). The function computes all null counts for a table in **one Spark pass** (`groupBy("league").agg(sum(isNull))` for every column).

| Table.column | Nulls (PL / LL / SA / L1) | Why it is not an error |
|---|---|---|
| events.player | 4,737 / 4,853 / 5,309 / 5,494 | system events (R7) |
| events.x | 8,077 / 9,182 / 10,078 / 10,123 | non-spatial events |
| events.duration | about 26% in each league | instant events have no duration |
| shots.opponents_in_cone | 73 / 81 / 117 / 83 | penalties without freeze frame (R8) |
| passes.recipient | 28,294 / 35,948 / 15,455 / 16,241 | the pass did not reach a team-mate |
| passes.body_part | about 7–8% | not recorded for some pass types |
| matches.referee | 0 / 19 / 0 / 30 | not published by the source |
| matches.stadium | 0 / 0 / 0 / 5 | not published by the source |

Key columns that must never be null (scores, dates, `statsbomb_xg`, shot end location) have 0 nulls.

## 5.2 Duplicates

Three duplicate checks, all 0: duplicate event ids (R1), duplicate match ids in the matches file (`duplicate_match_id`), and duplicate team lineups for the same match and team (`duplicate_lineup`), all in `quality_report` (line 315).

## 5.3 Invalid records

Invalid values are corrected, flagged and counted, never silently deleted: off-pitch locations (R2, 15), negative durations (R3, 5), inconsistent team names (R10, 33,947).

## 5.4 Validation checks

* R9: event goals = final score for all 1,517 matches;
* `matches_without_events` = 0: every match has its event file;
* `events_silver_rows` = `events_raw_rows` = 5,321,459: no event was lost between bronze and silver;
* schema drift (bronze): fields in the raw files that the stored schema lacks are reported.

**Say:** *"Our rule was: never delete or invent data silently. Every rule is counted per league in a report generated by the pipeline itself, and the final check, that goals in the events reproduce every official score, came out at zero mismatches."*

# 6. How the data changes at each stage

| Stage | Rows | Shape | Example of one record |
|---|---:|---|---|
| Raw JSON | 5,321,459 events in 1,517 files | nested JSON, untyped text | `{"id": "...", "type": {"id": 30, "name": "Pass"}, "location": [61.0, 40.1], "pass": {"recipient": {...}, "length": 12.3, ...}}` |
| Bronze events | 5,321,459 | Parquet, 46 top-level columns, still nested, typed by the stored schema, plus `match_id`, `competition_id`, `season_id`, `league` | same content, columnar and compressed |
| Silver events | 5,321,459 | flat, 28 columns: `type`, `team`, `player`, `x`, `y`, `duration`, flags | `type = "Pass", team = "Leicester City", x = 61.0, y = 40.1, under_pressure = false` |
| Silver passes | 1,481,813 | one row per pass with `outcome`, `completed`, `outcome_known`, `is_progressive` | `outcome = "Complete", completed = true` |
| Silver shots | 37,888 | one row per shot with `distance`, `angle`, `opponents_in_cone`, `is_goal` | |
| Silver player_minutes | 57,665 | one row per player per match | `minutes = 90.0, started = true` |
| Gold league_table | 80 | one row per team | `Leicester City, played 38, points 81, position 1` |
| Gold player_season | 2,681 | one row per player and team | goals, xG, passes, per-90 rates |

Row counts are equal from raw to silver events: cleaning corrected values but removed nothing (there were no duplicates). The reduction happens in gold, by aggregation.

# 7. PySpark DataFrames and transformations

## 7.1 Concepts in simple terms

| Concept | Simple meaning | Where in our code |
|---|---|---|
| SparkSession | the entry point that starts Spark | `utils.get_spark` (line 15) |
| DataFrame | a distributed table with a schema | every function in bronze.py and clean.py takes and returns DataFrames |
| Transformation | a step that describes a new DataFrame (`select`, `filter`, `withColumn`, `join`, `groupBy`); **lazy**: nothing runs yet | e.g. `clean_events` |
| Action | a step that makes Spark actually compute (`count`, `collect`, `write`) | `write(...)`, `.count()` in the report |
| Lazy evaluation | Spark builds a plan from all transformations and optimises it before running | the whole silver build runs at `.write` |
| Partition | one chunk of a DataFrame processed by one task | Parquet partitioned by competition and season |

## 7.2 The Spark session (`utils.get_spark`, line 15)

* `master("local[*]")`: use all CPU cores of the machine (only when no spark-submit settings are given);
* `spark.driver.memory` 4g (overridable with `FSA_DRIVER_MEMORY`);
* `spark.sql.shuffle.partitions` = 8 instead of the default 200, because 200 tiny partitions would waste time on a laptop;
* `spark.sql.sources.partitionOverwriteMode = dynamic`: re-running one league overwrites only that league's partitions;
* session time zone UTC; Arrow enabled for fast Spark → pandas conversion.

## 7.3 Transformations used in preprocessing

| Transformation | What it does | Example in our code |
|---|---|---|
| `spark.read.schema(...).json(files)` | read JSON with a stored schema, no inference | `read_matches`, `read_per_match` |
| `withColumn` | add or replace a column | `match_id` from file name; `league` from a map |
| `input_file_name()` + `regexp_extract` | which file a row came from → match id | `read_per_match` (line 64), `match_id_from_path` |
| `select` + `alias` | flatten nested fields into columns | `clean_events`: `F.col("type.name").alias("type")` |
| `filter` | keep rows by a condition | `build_shots`: `type.name == "Shot"` |
| `when / otherwise`, `coalesce` | conditional values, null defaults | R3, R4, R6 |
| `join(F.broadcast(small), ...)` | join a large table to a small one without a shuffle | league keys (bronze), team names (R10) |
| `unionByName` | stack two DataFrames by column name | home and away sides in `canonical_team_names` |
| `explode`, `explode_outer` | one row per array element | lineups → players → position spells (`build_player_minutes`) |
| Window `row_number`, `first` | rank rows within a group | R1 dedupe; main position per player per match |
| Higher-order functions `filter`, `transform`, `size` on arrays | work inside an array without exploding it | freeze-frame features in `build_shots` |
| `withField` | change one field inside a struct | R10 on `team.name` |
| `groupBy().agg()` | aggregate | quality report, missing values, minutes |
| `write.partitionBy().parquet()` | store results | every layer |

# 8. Filtering, aggregations and other Spark operations

## 8.1 Filtering and partition pruning

`clean.run` (line 443) reads bronze with `competition_id.isin(...) & season_id == 27`. Because bronze is partitioned by those two columns, Spark reads only the selected folders (**partition pruning**) and only the columns it needs (**column pruning**, a Parquet feature). Our benchmark (`reports/benchmarks.md`, Premier League, best of 3): counting events by type took **3.16 s from raw JSON** and **0.43 s from bronze Parquet**.

## 8.2 Broadcast joins

A normal join shuffles both tables across the cluster by the join key. When one side is small, Spark can send a copy of it to every task instead (**broadcast hash join**), so the big table never moves. We broadcast the 1,517-row keys table onto 5.3 M events (bronze) and the team-name map (R10). Benchmark: passes × matches join **0.44 s broadcast vs 0.60 s sort-merge**.

## 8.3 Caching

`cache()` keeps a DataFrame in memory when it is used more than once: the keys table in bronze, the canonical names in silver, the slim events table and `team_match_stats` in gold. Benchmark: three aggregations on filtered events **0.90 s without cache, 0.43 s after `cache()`**.

## 8.4 Aggregations

* Quality report `_by_league` (line 288): many conditional counts in **one pass** per table: `sum(when(cond, 1).otherwise(0))` for each check, grouped by league.
* `build_player_minutes` (line 249): sums position spells into minutes per player per match; a spell without an end time lasts until the match's last event.
* Gold `team_match_stats` (line 76): shots, xG, passes, completion and possession share per team per match, using groupBy on shots, passes and events and then joins.
* Gold `player_season` (line 187): season totals per player and team, then per-90 rates (`value / (minutes / 90)`).

## 8.5 Window functions

A window function computes a value for each row from a group of related rows, without collapsing them.

* R1 dedupe: `row_number()` over `partitionBy("id")`.
* Player minutes: `first(position)` over the longest spell → main position.
* Gold `team_form` (line 103): `sum(points)` over each team's matches ordered by date gives cumulative points; `rowsBetween(-4, 0)` gives form over the last 5 matches; `rank()` per match number gives the league position after each round.
* Possession share: count of events / `sum(count) over (partition by match_id)`.

## 8.6 Spark SQL

`league_table` (analytics.py line 55) registers a temporary view and runs SQL with `GROUP BY` and `RANK() OVER (PARTITION BY competition_id ORDER BY points, goal difference, goals for)`. This rebuilds the official final tables from match results (Leicester 81 points, Barcelona 91, Juventus 91, PSG 93) and is tested in `test_analytics.py::test_league_table_points_and_rank`.

## 8.7 Higher-order functions on the freeze frame

`build_shots` counts defenders between the ball and the goal without exploding the array:

```python
opp = "filter(shot.freeze_frame, p -> NOT p.teammate)"
F.expr(f"size(filter({opp}, p -> {_in_cone_expr('x', 'y')}))").alias("opponents_in_cone")
```

`_in_cone_expr` (line 148) is a point-in-triangle test (shot location, left post, right post) written as a SQL lambda. Exploding 37,888 shots × up to 22 players would create a large intermediate table and a shuffle; the higher-order function does the work inside each row.

# 9. Files, functions and code sections

## 9.1 `src/bronze.py` (157 lines)

| Function (line) | Input | Output | Purpose |
|---|---|---|---|
| `match_id_from_path` (43) | column with a file path | long column | regex `(\d+)\.json$` |
| `read_matches` (52) | Spark, raw folder, leagues | DataFrame of matches with `competition_id`, `season_id`, `league` | stored schema, multiLine JSON, league name via `create_map` |
| `read_per_match` (64) | Spark, raw folder, "events"/"lineups", keys DataFrame | events or lineups with league keys | stored schema, `input_file_name`, broadcast join |
| `schema_drift` (81) | Spark, file list, stored schema | list of field paths missing from the stored schema | infer a sample, compare leaf paths |
| `write` (102) | DataFrame, path | Parquet on disk | `partitionBy("competition_id", "season_id")` |
| `run` (110) | leagues, folders | summary dict (matches, rows, drift) | orchestrates the stage; lineups repartitioned to avoid many tiny files |

Stored schemas: `src/schemas/events_schema.json`, `lineups_schema.json`, `matches_schema.json`, loaded by `utils.load_schema`.

## 9.2 `src/clean.py` (499 lines)

| Function (line) | Input | Output | Rules |
|---|---|---|---|
| `_clip` (51) | column, bounds | clipped column, nulls kept | R2 |
| `clock_to_minutes` (59) | "MM:SS" string column | minutes (double) | lineups |
| `duplicate_ids` (66) | bronze events | ids that occur more than once | R1 |
| `dedupe_events` (71) | bronze events | events with one row per id | R1 |
| `canonical_team_names` (84) | bronze matches | `team_id, canonical` | R10 |
| `team_name_mismatches_by_league` (99) | events, names | {league: count} | R10 count |
| `standardise_team_names` (107) | events, names | events with canonical names | R10 |
| `clean_events` (123) | deduped events | silver events, 28 flat columns | R2, R3, R6, R7 |
| `_in_cone_expr` (148) | shot x, y column names | SQL lambda text | cone test |
| `build_shots` (160) | deduped events | silver shots | R8 |
| `build_passes` (204) | deduped events | silver passes | R4, R5 |
| `build_matches` (235) | bronze matches | silver matches with `result` H/D/A | |
| `build_player_minutes` (249) | bronze lineups, silver events | minutes per player per match | |
| `MISSING_COLUMNS` (280) | | columns reported for nulls | |
| `_by_league` (288) | DataFrame, named conditions | {check: {league: rows}} | one pass |
| `score_mismatches` (299) | events, shots, matches | matches whose event goals ≠ score | R9 |
| `quality_report` (315) | bronze and silver tables | list of checks with per-league counts | all |
| `missing_values` (392) | silver tables | nulls per column and league | |
| `write_report` (408) | rows, missing | `reports/data_quality_<tag>.md` and `.json` | |
| `run` (443) | leagues, folders | report rows | orchestrates the stage |

## 9.3 `src/analytics.py` (parts relevant to Spark processing)

`team_match_rows` (39), `league_table` (55), `team_match_stats` (76), `team_form` (103), `team_season` (119), `player_season` (187), `write_gold` (273), `run` (279).

## 9.4 Tests (`python -m pytest -q tests/test_bronze.py tests/test_clean.py`)

* `test_bronze.py`: league resolution, `match_id_from_path`, stored schemas load and contain the fields the pipeline uses, end-to-end run on tiny files.
* `test_clean.py` (11 tests): clipping and flag, missing location stays null, negative duration, under-pressure default and system events, duplicates dropped, null pass outcome → Complete, shot geometry and freeze-frame features, `clock_to_minutes`, match result column, R10 names, quality report split by league.

The full suite: 118 passed, 1 skipped (Linux run on 12 Dec 2026; not run on Windows from here).

# 10. Inputs and outputs of the key functions (worked view)

| Step | Input | Output |
|---|---|---|
| `read_matches` | 4 JSON files | 1,517 rows |
| `read_per_match("events")` | 1,517 JSON files + keys | 5,321,459 rows, nested |
| `read_per_match("lineups")` | 1,517 JSON files + keys | 3,034 rows (one per team per match) |
| `dedupe_events` | 5,321,459 rows | 5,321,459 rows (0 duplicates) |
| `standardise_team_names` | 5,321,459 rows | same rows; 33,947 Ligue 1 names replaced |
| `clean_events` | nested events | 5,321,459 flat rows, 28 columns |
| `build_shots` | events where type = Shot | 37,888 rows |
| `build_passes` | events where type = Pass | 1,481,813 rows |
| `build_matches` | bronze matches | 1,517 rows |
| `build_player_minutes` | 3,034 lineups + events | 57,665 rows |
| `quality_report` | all of the above | 21 checks × 4 leagues |
| `league_table` (gold) | 1,517 matches → 3,034 team-match rows | 80 rows |

# 11. Verified numbers to quote

| Fact | Value | Source |
|---|---|---|
| Raw files / size | 3,038 / 4.3 GB | `du`, downloader |
| Matches | 1,517 (L1: 377) | quality report |
| Events (bronze = silver) | 5,321,459 | quality report |
| Shots / passes | 37,888 / 1,481,813 | quality report |
| Player-match rows | 57,665 | silver/player_minutes |
| Duplicates (events, matches, lineups) | 0 / 0 / 0 | quality report |
| Locations clipped | 15 | R2 |
| Negative durations | 5 | R3 |
| Passes Unknown outcome | 9,620 | R5 |
| System events | 20,393 | R7 |
| Shots without freeze frame | 354 (all penalties) | R8 |
| Score mismatches | 0 | R9 |
| Team names standardised | 33,947 (Ligue 1) | R10 |
| Layer sizes | 4.3 GB → 592 MB → 402 MB → 4.9 MB | `du -sh` |
| JSON vs Parquet read | 3.16 s vs 0.43 s (PL) | `reports/benchmarks.md` |
| Broadcast vs sort-merge | 0.44 s vs 0.60 s | same |
| No cache vs cache | 0.90 s vs 0.43 s | same |

# 12. How to present your part

**Slides that belong to you:** Dataset, Workflow (pipeline), Data cleaning and preprocessing, How we use Apache Spark, and the Data Quality dashboard page.

**Flow (about 3–4 minutes):**

1. The data: 4 leagues, 1,517 matches, 5.3 M nested events, 3,038 files, 4.3 GB.
2. Why Spark: too big and too nested for one pandas process; Spark reads files in parallel and optimises the plan.
3. Bronze: native Spark reading with stored schemas, match id from the file name, broadcast join, partitioned Parquet; 4.3 GB → 592 MB.
4. Silver: the ten rules, with two examples (R4 null outcome = complete; R10 Ligue 1 names).
5. Quality: every rule counted per league; zero duplicates; R9 zero mismatches.
6. Performance: Parquet 0.43 s vs JSON 3.16 s; broadcast join; cache.
7. Hand-over: "these clean tables feed the analysis, the xG model and the dashboard."

**Live demo option:** open the Data Quality page, point at the R1–R10 table and the per-league counts, then at the missing-values table.

# 13. Likely questions with answers

**Q1. Why did you need Spark? Could pandas do this?**
Pandas loads everything into one process's memory. 4.3 GB of nested JSON expands to much more in memory, and flattening the nested structures in Python is slow. Spark reads the 3,038 files in parallel, keeps the nested types, and optimises the whole plan before running. Once the data is reduced to 4.9 MB of gold tables, we do use pandas, in the dashboard.

**Q2. What is the difference between bronze and silver?**
Bronze is a lossless copy: same nested structure as the JSON, just stored as typed, compressed, partitioned Parquet with league keys. Silver is cleaned and flattened: rules R1–R10 applied, one table per analysis object (events, shots, passes, matches, player minutes).

**Q3. Why stored schemas instead of letting Spark infer?**
Inference reads the data an extra time (expensive on 3,038 files), and it can guess different types for different files, for example an integer in one match and a double in another. A stored schema is fast and guarantees the same types every run. We still detect new fields with the schema-drift check.

**Q4. How do you know which match an event belongs to?**
The event files do not contain the match id; it is the file name. We add `input_file_name()` and extract the number with a regular expression (`match_id_from_path`), then broadcast-join the league keys.

**Q5. Did you remove any rows?**
No events were removed: bronze and silver both have 5,321,459 events, and there were no duplicates. Invalid values were corrected and flagged instead (15 clipped locations, 5 negative durations). We prefer correcting and counting over deleting, so nothing disappears silently.

**Q6. How did you handle missing values?**
We do not invent values. Nulls stay null unless the source documentation defines their meaning (null pass outcome = complete; null under_pressure = false). We count nulls per column and league, and we can explain each one, for example a pass without recipient did not reach a team-mate.

**Q7. How do you know the cleaned data is correct?**
Rule R9: we count goals from the events and compare them with the official score of each match. All 1,517 matches match. We also check every match has events, there are no duplicate ids, matches or lineups, and the row counts stay equal from bronze to silver. Plus 11 unit tests for the cleaning rules.

**Q8. Why partition by competition and season?**
Most queries select one or more leagues. With partitioned folders, Spark reads only the folders it needs (partition pruning), and re-running one league overwrites only its partitions (dynamic overwrite mode).

**Q9. What is a broadcast join and where did you use it?**
When one table is small, Spark sends a copy to every task, so the big table is not shuffled. We broadcast the 1,517-row league keys onto 5.3 million events, and the team-name map for R10. It was 0.44 s against 0.60 s for a sort-merge join in our benchmark.

**Q10. What is lazy evaluation?**
Transformations like select, filter and join only build a plan. Spark runs it when an action such as `write` or `count` is called, after the Catalyst optimiser has combined and reordered the steps, for example pushing filters down to the Parquet reader.

**Q11. Why is R4 a recoding and not missing data?**
StatsBomb's documentation says completed passes have no outcome; only unsuccessful ones do. Treating null as missing would make the completion rate meaningless. After recoding, 1,136,687 passes are complete.

**Q12. What was the Ligue 1 team-name problem?**
The same team id appeared with two spellings for Marseille and Caen. Group-bys on name would split one club into two. We take one canonical name per id from the matches file and replace it everywhere with a broadcast join: 33,947 event rows changed.

# 14. Difficult technical questions

**Q13. Explain the null bug in `_clip`.**
`greatest` and `least` ignore nulls: `greatest(null, 0)` returns 0. So clipping a missing location to [0, 120] would turn it into 0, the corner of the pitch. We wrap the expression in `when(c.isNull(), null)` so a missing location stays missing. A unit test (`test_missing_location_stays_null`) guards it.

**Q14. Why check for duplicates before running the window in R1?**
A window partitioned by id shuffles all 5.3 million full nested rows. `duplicate_ids` groups only the id column, which is much lighter. If it finds nothing, which is our case, the expensive step is skipped.

**Q15. How do higher-order functions avoid an explode?**
`filter(array, lambda)` and `size()` run inside each row. Exploding the freeze frame would create one row per visible player (up to 22 per shot), shuffle them to aggregate back, and then join to the shots. The higher-order function computes the count in place.

**Q16. Why does `size()` need special handling?**
In Spark, `size(null)` returns −1 by default, not null. For penalties without a freeze frame the count would be −1, a wrong value. We set the feature to null whenever `has_freeze_frame` is false.

**Q17. How is R9 computed, and why only periods 1 to 4?**
Goals = shots with outcome Goal in periods 1–4 plus "Own Goal For" events, grouped by match and team, then left-joined to home and away teams. Period 5 is a penalty shoot-out, which does not count towards the score. Own goals are recorded as "Own Goal For" for the benefiting team, so they count for that team.

**Q18. Why `spark.sql.shuffle.partitions = 8`?**
The default is 200, designed for clusters. On one laptop, 200 small tasks per shuffle add scheduling overhead. Eight partitions fit the number of cores and the data size per shuffle.

**Q19. How are minutes played computed?**
Lineups list each player's position spells with "from" and "to" clocks. `build_player_minutes` explodes players and spells, converts "MM:SS" to minutes, sets a missing "to" (still on the pitch at the end) to the match's last event time, sums spell lengths, and marks a player as a starter if a spell starts at minute 0. We do not use the "Starting XI" label, because one Premier League lineup labels its starters "Tactical Shift".

**Q20. What does the quality report cost in Spark terms?**
`_by_league` computes all checks for one table in a single aggregation, using conditional sums, instead of one `count()` per check. So the report is a handful of passes over the data, not dozens.

**Q21. What would change on a real cluster?**
The code stays the same: only the master URL and memory settings change. Shuffle partitions would go back up, and the parallel file reading and broadcast joins would scale across executors.

**Q22. What is schema drift and how do you detect it?**
Schema drift means the source adds or changes fields over time. `schema_drift` infers the schema of a sample of raw files, lists all leaf paths, and reports the paths that the stored schema does not have, so a new field is noticed instead of being silently dropped.

# 15. Practice scripts

## 15.1 Two-minute version

"My part was data preprocessing and Spark data processing. We start from StatsBomb Open Data: four leagues of the 2015/16 season, 1,517 matches, 5.3 million nested events in 3,038 JSON files, 4.3 gigabytes.

The pipeline has three layers. Bronze reads every file natively in Spark with stored schemas, takes the match id from the file name, attaches the league with a broadcast join, and writes Parquet partitioned by competition and season. That alone shrinks 4.3 gigabytes to under 600 megabytes, and reading it is seven times faster: 0.43 seconds against 3.16.

Silver applies ten cleaning rules. For example, a null pass outcome means the pass was completed, so we recode it; off-pitch coordinates are clipped and flagged; and in Ligue 1 two clubs had two spellings, so 33,947 rows were standardised by team id. We never delete or invent data silently: every rule is counted per league.

Finally we validate. There are zero duplicates, and goals counted from the events reproduce all 1,517 official scores. These clean tables feed our analysis, the xG model and the dashboard."

## 15.2 Four-minute version

"I was responsible for data preprocessing and Spark data processing: turning raw files into clean, reliable tables.

**The data.** StatsBomb Open Data for the 2015/16 Premier League, La Liga, Serie A and Ligue 1. One JSON file per match with about 3,500 events each: passes, shots, tackles, each with pitch coordinates and nested details. A shot even contains a freeze frame with the position of every visible player. In total 1,517 matches, 5,321,459 events, 3,038 files and 4.3 gigabytes. Ligue 1 has 377 matches because three were never published.

**Why Spark.** This is too big and too nested to handle comfortably in one pandas process. Spark reads files in parallel, keeps the nested types, and optimises the whole plan before running it.

**Bronze.** We read the JSON with stored schemas, so there is no inference pass and types are identical in every run. The match id is not inside the event files, so we take it from the file name with `input_file_name`. We attach the league with a broadcast join of a 1,517-row keys table, so the 5 million events are never shuffled, and we write Parquet partitioned by competition and season. A schema-drift check warns us if the source adds fields.

**Silver.** Here are the ten cleaning rules. R1 removes duplicate event ids, and we found none. R2 clips 15 off-pitch locations but keeps missing locations null; Spark's greatest and least functions would otherwise turn a null into zero. R3 nulls 5 negative durations. R4 and R5: a null pass outcome means complete, while 'Unknown' outcomes are kept but excluded from completion percentage. R6 sets absent pressure flags to false. R7 flags 20,393 system events without a player. R8 keeps 354 penalties that have no freeze frame, with null features. R9 checks every score. R10 gives each team id one name, which fixed 33,947 Ligue 1 rows. We then build flat tables: 5.3 million events, 37,888 shots, 1.48 million passes, 1,517 matches and 57,665 player-match rows for minutes played.

**Quality.** Every rule and every null is counted per league in a report written by the pipeline itself. There are no duplicate events, matches or lineups, no event is lost between bronze and silver, and goals counted from the events reproduce all 1,517 official scores.

**Processing for gold.** From silver we filter, join and aggregate with Spark: the league table with Spark SQL and RANK over a window, team form with rolling windows, player totals with per-90 rates. We measured our choices: Parquet 0.43 seconds against 3.16 for JSON, a broadcast join 0.44 against 0.60, and caching halved repeated aggregations.

That is the foundation everything else in our project stands on."
