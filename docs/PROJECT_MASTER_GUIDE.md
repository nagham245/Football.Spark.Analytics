# Project Master Guide: Football Spark Analytics

This guide explains the whole project, from the basic idea to the level of detail an examiner may ask
about. Every claim points to the file and function that implements it, so a team member who did not write a
part can still find it and explain it. Line numbers refer to the default branch `claude/project-thread-x2qooa`
on 12 Dec 2026; if code moves, search for the function name.

All numbers come from the four-league run (`reports/data_quality_PL_LL_SA_L1.*`, `reports/model/*`, gold
tables). They were rechecked against the data on 12 Dec 2026.

**Contents:** A. Overview · B. Dataset · C. Collection and preprocessing · D. Apache Spark · E. EDA and
football analytics · F. Machine learning · G. Dashboard · H. Findings and conclusion · I. Repository map

---

## A. Project overview

**What it does.** Football Spark Analytics takes the complete public event data of four European football
leagues for the 2015/16 season (Premier League, La Liga, Serie A, Ligue 1). It processes the data with Apache
Spark into clean, analysis-ready tables, trains two Spark MLlib models (an expected-goals model and a
player-role clustering), and presents the results in a seven-page interactive Streamlit dashboard.

**The problem.** A match produces about 3,500 recorded events (passes, shots, tackles, carries…), each with
pitch coordinates and nested details. Scorelines hide most of this: a team can win while creating worse
chances, and a striker can score more than his chances justify. The project asks three questions:
1. Which measurable things (chance quality, possession, home advantage, timing) go with winning?
2. How likely was each shot to be scored? This is the expected goals (xG) model.
3. Which types of players exist, judged by what they do on the pitch rather than by their listed position?
   This is the clustering.

**Why football analytics is useful.** Clubs use event data for scouting (finding under-valued players), for
opponent analysis and for judging performance beyond luck. Points follow chance quality more closely than
they follow results in single matches, so xG is a better guide to future performance than goals.

**Why this project fits a Big Data course.** The data is large and awkward: 3,038 nested JSON files (4.3 GB)
and 5.3 million events with arrays inside arrays (freeze frames of every player's position at each shot). It
needs joins across events, lineups and matches. Pandas would have to load everything into memory at once;
Spark reads the files in parallel, prunes columns and keeps the work out of the driver.

**Objectives**
1. Collect and document a real, large dataset (StatsBomb Open Data).
2. Clean and validate it with measured rules, reported per league.
3. Use Spark meaningfully: DataFrames, Spark SQL, joins, window functions, higher-order functions, MLlib.
4. Explore the data and find patterns (EDA notebook, Findings page).
5. Build and properly evaluate an xG model, and a player-role clustering.
6. Present everything in an interactive dashboard with KPIs, charts and filters.

**Main features:** a bronze/silver/gold pipeline · a per-league data-quality report · 11 gold tables · an xG
model (3 algorithms, tested on unseen matches) · KMeans player roles · a 7-page dashboard · 118 automated
tests.

---

## B. Dataset

**Source.** StatsBomb Open Data: https://github.com/statsbomb/open-data (free for research and
non-commercial use, with attribution: "Data provided by StatsBomb"). We use the raw JSON files from that
repository, downloaded by `scripts/download_statsbomb.py`.

**Leagues and season** (`src/config.py:31` `LEAGUES`; StatsBomb competition id / season id):

| Code | League | competition_id | season_id | Matches | Events |
|---|---|---:|---:|---:|---:|
| PL | Premier League | 2 | 27 | 380 | 1,313,773 |
| LL | La Liga | 11 | 27 | 380 | 1,295,354 |
| SA | Serie A | 12 | 27 | 380 | 1,353,739 |
| L1 | Ligue 1 | 7 | 27 | **377** | 1,358,593 |
| | **Total** | | | **1,517** | **5,321,459** |

Three Ligue 1 matches are not published by StatsBomb, so six Ligue 1 teams have 37 matches and PSG's points
(93) are lower than their real total (96). The Bundesliga 2015/16 has only 34 open matches and is excluded
(comment in `src/config.py`).

**Files and structure** (`data/raw`, never modified):

| File | Count | Content |
|---|---:|---|
| `matches/<competition>_<season>.json` | 4 | one list per league: match id, date, teams, score, stadium, referee, match week |
| `events/<match_id>.json` | 1,517 | every event of the match, in order |
| `lineups/<match_id>.json` | 1,517 | both squads with player ids and position spells (from/to clock) |

**Entities:** 80 clubs; 2,681 player-team seasons; 37,888 shots (37,488 non-penalty); 1,481,813 passes.

**Important event columns** (stored schema `src/schemas/events_schema.json`):

| Column | Type | Meaning |
|---|---|---|
| `id` | string (UUID) | event id |
| `index` | long | order of the event in the match |
| `period`, `minute`, `second`, `timestamp` | long / string | match clock (periods 1–2; 3–4 = extra time; 5 = shoot-out) |
| `type.name` | string | event type: Pass, Shot, Pressure, Carry, Ball Recovery… |
| `team`, `player`, `position` | struct (id, name) | who did it |
| `possession`, `possession_team` | long / struct | possession sequence number and the team in possession |
| `play_pattern.name` | string | how the possession started: Regular Play, From Corner, From Counter… |
| `location` | array<double> [x, y] | pitch position, 120 × 80 yards, attacking left to right |
| `duration` | double | seconds |
| `under_pressure`, `counterpress` | boolean (null = false) | context flags |
| `pass.*` | struct | recipient, end_location, length, height, outcome (null = complete), cross, shot_assist, goal_assist… |
| `shot.*` | struct | statsbomb_xg, outcome, body_part, technique, type, first_time, one_on_one, end_location, **freeze_frame** (array of players: location, teammate flag, position) |

**Limitations of the data.** One season only (2015/16); event data, not tracking data (players off the ball
are seen only in shot freeze frames); three Ligue 1 matches are missing; StatsBomb's own xG in the data comes from
a commercial model we cannot inspect; 2015/16 player names and clubs only.

**Attribution** is in `README.md` (Credits), `data/README.md`, `report/REPORT.md` §2 and the footer of
every dashboard page (`dashboard/app.py:28` `ATTRIBUTION`).

---

## C. Data collection and preprocessing

The pipeline has five stages, each a standalone script that reads the previous layer from disk
(`scripts/run_windows.ps1` runs them in order).

```
download ─► raw JSON ─► bronze.py ─► bronze Parquet ─► clean.py ─► silver Parquet ─► analytics.py ─► gold Parquet ─► dashboard
                                                                 └─► xg_model.py, player_roles.py (MLlib) ─► gold + reports
```

### C.1 Collection: `scripts/download_statsbomb.py`
* `main` (line 81) reads the four matches files, then downloads one events and one lineups file per match
  with 8 threads.
* `fetch` (line 43) retries network errors; `save` (line 64) validates the JSON, writes `<file>.part` and
  renames it, so an interrupted run never leaves a broken file. A re-run skips files already present.
* Result: 4 + 1,517 × 2 = **3,038 files, 4.3 GB**. Standard library only, no API key.

### C.2 Loading: `src/bronze.py`
| Step | Function (line) | What happens |
|---|---|---|
| Read matches | `read_matches` (52) | `spark.read.schema(...).option("multiLine", True).json(files)`; league name added with `create_map` |
| Read events and lineups | `read_per_match` (64) | read with the **stored schema** (`src/schemas/*.json`, loaded by `utils.load_schema`), so there is no slow inference pass and types are stable |
| Match id | `match_id_from_path` (43) | `input_file_name()` + `regexp_extract`: the id is the file name |
| League keys | `read_per_match` | **broadcast join** to the 1,517-row match-key table |
| Inspection | `schema_drift` (81) | infers the schema of 25 sample files and lists fields missing from the stored schema (none found) |
| Storage | `write` (102) | Parquet, `partitionBy("competition_id", "season_id")` |

Bronze is a lossless copy: same nested structure, plus league keys. Nothing is cleaned yet, so cleaning can be
changed and re-run without parsing the JSON again.

### C.3 Inspection, cleaning, validation: `src/clean.py`
Each rule is applied and **counted per league** in the quality report.

| Rule | Problem | Decision | Code (line) | Count (PL / LL / SA / L1) |
|---|---|---|---|---|
| R1 | duplicate event id | keep the first (window `row_number`); the window only runs if duplicates exist | `dedupe_events` (71) | 0 / 0 / 0 / 0 |
| R2 | location outside 120 × 80 | clip to the pitch, flag it; **missing locations stay null** | `_clip` (51), `clean_events` (123) | 3 / 9 / 1 / 2 |
| R3 | negative duration | set to null, flag it | `clean_events` | 2 / 2 / 0 / 1 |
| R4 | pass outcome null | = "Complete" (StatsBomb convention) | `build_passes` (204) | — |
| R5 | pass outcome "Unknown" | kept, excluded from completion % | `build_passes` (`outcome_known`) | 1,961 / 2,465 / 2,699 / 2,495 |
| R6 | under_pressure / counterpress null | = false | `clean_events` | — |
| R7 | events without a player (system events) | kept, excluded from player stats | `clean_events` (`is_system_event`) | 4,737 / 4,853 / 5,309 / 5,494 |
| R8 | shot without freeze frame | kept, freeze-frame features null | `build_shots` (160) | 73 / 81 / 117 / 83 |
| R9 | goals in events ≠ final score | validation: must be 0 | `score_mismatches` (299) | 0 / 0 / 0 / 0 |
| R10 | one team id with several names | one canonical name per id, from the matches file | `canonical_team_names` (84), `standardise_team_names` (107) | 0 / 0 / 0 / 33,947 |

**Missing values.** `missing_values` (392) counts nulls per key column of every silver table, per league
(`MISSING_COLUMNS`, line 280), and writes `reports/missing_values_<tag>.json`. Most nulls are meaningful
rather than errors: a pass without a recipient did not reach a team-mate, and 37,460 events (for example
substitutions) have no location. The referee is missing for 49 matches and the stadium for 5 Ligue 1 matches;
neither is used in any analysis.

**Duplicates.** Event ids (R1), match ids and lineup rows (player per match) are all checked: 0 duplicates.

**Outliers.** Only physically impossible values are changed: coordinates off the pitch (R2) and negative
durations (R3). Extreme but real values (long-range goals, a 40-goal striker) are kept.

**Bug found and fixed during the audit.** Spark's `greatest`/`least` ignore nulls, so missing locations had
become (0, 0). `_clip` now keeps nulls (`tests/test_clean.py::test_missing_location_stays_null`). Shots and
passes always have a location, so no model input or gold table changed.

**Transformation into silver tables** (`run`, line 443), each partitioned by competition and season:

| Silver table | Built by | One row per | Notes |
|---|---|---|---|
| `events` | `clean_events` | event | flat core columns, flags |
| `shots` | `build_shots` | shot | distance, angle, freeze-frame features (§D.6) |
| `passes` | `build_passes` | pass | completion, progressive, cross, assist flags |
| `matches` | `build_matches` (235) | match | result H/D/A |
| `player_minutes` | `build_player_minutes` (249) | player per match | minutes from lineup spells; a spell without an end lasts until the last event |

**Before and after.** Bronze: 5,321,459 nested events, 3 team-name variants in Ligue 1, 37,460 missing
locations. Silver: the same 5,321,459 events (nothing dropped, because there were no duplicates), one name per
team, 15 locations clipped, 5 durations nulled, R9 = 0 in every league. The report is in
`reports/data_quality_PL_LL_SA_L1.md`, and the **Data Quality** dashboard page shows it.

---

## D. Apache Spark / PySpark

### D.1 What Spark is and why we use it
Apache Spark is a distributed data-processing engine. You describe *what* to compute on DataFrames (tables
spread over partitions). Spark's optimiser (Catalyst) turns that into a physical plan, and executors run it in
parallel. PySpark is its Python API. We use it because:
* the input is 4.3 GB of nested JSON in 3,038 files: Spark reads files in parallel and never loads all of them into
  one Python process;
* we need many joins and grouped aggregations over 5.3 M rows, which Spark plans and runs in parallel;
* nested arrays (freeze frames) can be processed in place with higher-order functions, without exploding them
  into millions of rows;
* MLlib trains and cross-validates models on the same DataFrames.

### D.2 Architecture in this project
```
            ┌──────────────── Spark application (one per stage script) ────────────────┐
 Python ──► │ Driver: SparkSession, builds the plan (Catalyst), schedules tasks         │
 script     │   │                                                                       │
            │   ▼   tasks (one per partition)                                           │
            │ Executors: local[*] = one worker thread per CPU core on this machine      │
            │   read JSON / Parquet ─► filter / join / aggregate ─► write Parquet       │
            └───────────────────────────────────────────────────────────────────────────┘
```
We run Spark in **local mode** (`master("local[*]")`, `src/utils.py:15` `get_spark`). The driver and the
executors share one JVM on one machine, and parallelism comes from the CPU cores (4 on the team laptop). The code
is the same that would run on a cluster; only the master URL would change. **We do not claim to run on a
cluster.**

**SparkSession configuration** (`src/utils.py:21-34`):
| Setting | Value | Why |
|---|---|---|
| `spark.sql.shuffle.partitions` | 8 (`FSA_SHUFFLE_PARTITIONS`) | the default of 200 makes far too many tiny tasks on a laptop |
| `spark.sql.sources.partitionOverwriteMode` | dynamic | re-running one league overwrites only its partitions |
| `spark.sql.session.timeZone` | UTC | reproducible dates |
| `spark.sql.execution.arrow.pyspark.enabled` | true | fast `toPandas()` in the notebook |
| `spark.driver.memory` | 4g (`FSA_DRIVER_MEMORY`) | enough for 5.3 M events |
| `spark.local.dir` | `SPARK_LOCAL_DIRS` | Spark scratch space on a drive with room |

### D.3 DataFrames, transformations and actions
Transformations (`select`, `filter`, `join`, `groupBy`, `withColumn`) only build a plan; actions (`count`,
`collect`, `write`) run it. Example: in `bronze.run` everything before `write.parquet` is a plan, and the JSON
is parsed once, at the write. `reports/spark_plans/shots_x_matches_join.txt` is a saved physical plan
(`AdaptiveSparkPlan`, `BroadcastHashJoin`, `PartitionFilters: competition_id IN (2,11,12,7)`).

### D.4 Filtering
* Partition pruning on read: `spark.read.parquet(...).filter(F.col("competition_id").isin(comp_ids))`
  (`clean.run` line 446, `analytics.run` line 282). Spark reads only those folders (see `PartitionFilters` in
  the saved plan).
* Row filters: `bronze_events.filter(F.col("type.name") == "Shot")` (`build_shots`), non-penalty shots in
  `xg_model.model_frame` (69), 900+ minute outfield players in `player_roles.prepare` (40).

### D.5 Aggregations and grouping
* Conditional aggregation in one pass: `clean._by_league` (288) computes every quality check per league with
  `F.sum(F.when(cond, 1).otherwise(0))` grouped by league.
* Team per-match stats: `analytics.team_match_stats` (76) groups shots, passes and events by
  `(match_id, team)`.
* Player season totals and per-90 rates: `analytics.player_season` (187).

### D.6 Higher-order functions on nested arrays: `clean.build_shots` (160)
Each shot has a `freeze_frame` array with the location of every visible player. Without exploding it:
```python
opp = "filter(shot.freeze_frame, p -> NOT p.teammate)"
F.expr(f"size(filter({opp}, p -> {_in_cone_expr('x', 'y')}))")         # opponents in the shooting cone
F.expr(f"size(filter({opp}, p -> sqrt(pow(p.location[0]-x,2)+pow(p.location[1]-y,2)) < 5))")
F.expr("try_element_at(transform(filter(opp, p -> p.position.name = 'Goalkeeper'), p -> distance), 1)")
```
`_in_cone_expr` (148) generates a point-in-triangle SQL lambda: is the opponent inside the triangle formed by
the shooter and the two goalposts? Example: a shot from (108, 40) with one defender at (114, 40) gives
`opponents_in_cone = 1`.

### D.7 Joins
| Join | Where | Type |
|---|---|---|
| events/lineups × match keys | `bronze.read_per_match` | `F.broadcast(match_keys)`: the 1,517-row table is copied to every task, so the 5.3 M-row table is never shuffled |
| events × canonical team names | `clean.standardise_team_names` | broadcast, left |
| matches × goals (home and away) | `clean.score_mismatches` | two left joins on match and team |
| lineup spells × match end | `clean.build_player_minutes` | broadcast |
| team rows × shots × passes × possession | `analytics.team_match_stats` | left joins on `(match_id, team)`, plus a self-join for the opponent's xG |
| minutes × shots × passes × events | `analytics.player_season` | left joins on `(competition_id, league, player_id, team)` |
| shots × matches | `analytics.shots_map` | broadcast (plan saved) |
| players × cluster labels | `player_roles.run` | broadcast |

`reports/benchmarks.md`: broadcast hash join 0.44 s vs sort-merge 0.60 s on passes × matches.

### D.8 Spark SQL
Temp views and SQL queries in `analytics.py`:
```sql
-- analytics.league_table (55): final table, ranked inside each league
SELECT competition_id, league, team, COUNT(*) AS played, SUM(points) AS points, ...,
       RANK() OVER (PARTITION BY competition_id
                    ORDER BY SUM(points) DESC, SUM(goals_for) - SUM(goals_against) DESC,
                             SUM(goals_for) DESC) AS position
FROM team_matches GROUP BY competition_id, league, team
```
Input: `team_matches` (two rows per match, from `team_match_rows` (39) via `unionByName`). Output: 80 rows,
e.g. `Premier League | Leicester City | 38 | 81 | position 1`. `home_away` (133) and `league_comparison` (154,
CTEs `WITH s AS … p AS … m AS …`) are also Spark SQL.

### D.9 Window functions
* `RANK() OVER (PARTITION BY competition_id …)`: league position (`league_table`).
* `analytics.team_form` (103): cumulative points (`sum over w_team`), rolling 5-match form
  (`rowsBetween(-4, 0)`), position after every match (`rank over (competition_id, match_no)`).
* Possession share: `count / sum(count) over (partition by match_id)` (`team_match_stats`).
* `row_number` for de-duplication (`dedupe_events`) and `first` over spells for a player's main position
  (`build_player_minutes`).

### D.10 Output storage
* Parquet everywhere (columnar, compressed, typed). Bronze and silver are partitioned by
  `competition_id/season_id`; gold by `competition_id` (`analytics.write_gold` (273) repartitions first, so
  each partition is one file).
* Gold tables are small (about 5 MB), so the dashboard reads them with pandas without Spark.

### D.11 Performance choices (all measured or visible in the code)
| Choice | Evidence |
|---|---|
| Stored schemas instead of inference | `bronze.read_per_match`; no inference pass over 3,034 files |
| Parquet + column pruning + partition filter | `reports/benchmarks.md`: counting PL events 3.16 s from JSON vs 0.43 s from Parquet (7×) |
| Broadcast joins for small tables | saved plan; benchmark 0.44 s vs 0.60 s |
| `cache()` where a DataFrame is reused | `analytics.run` caches events and team stats (used by 5 gold tables); `xg_model.run` caches train/test (used by 3 cross-validated models); benchmark 0.90 s → 0.43 s |
| 8 shuffle partitions | `utils.get_spark` |
| Dedupe window only when needed | `dedupe_events` checks `limit(1).count()` first |

### D.12 Why this is meaningful Spark, not pandas with extra steps
Pandas would have to parse 4.3 GB of nested JSON into memory, which on a 16 GB laptop is not realistic, and it has no
query optimiser, partition pruning, lazy planning or parallel file reading. All heavy work in this project (parsing,
cleaning, joins, aggregations, model training) runs in Spark. Pandas is used only at the end, on gold tables of a few
MB, to draw charts. The dashboard never starts Spark, by design: it must open instantly in a demo.

---

## E. EDA and football analytics

The EDA is `notebooks/02_eda.ipynb` (generated by `scripts/build_eda_notebook.py`, executed with 0 errors).
Each section aggregates in Spark and converts only the small result to pandas for plotting.

| Notebook section | Metric | How it is calculated | What we found |
|---|---|---|---|
| 1 Data volume | events and matches per league | `groupBy(league).count()` | 1.30–1.36 M events per league, about 3,500 per match |
| 2 Event types | share of each type | `groupBy(type)` | passes and ball receipts dominate; shots are under 1% of events |
| 3 Shot distance | conversion by distance band | non-penalty shots bucketed by distance | 0–6 yd 44.7%, 6–12 yd 17.7%, 12–18 yd 12.0%, 18–25 yd 5.2%, 25+ yd 2.3% |
| 4 Shot locations | 2-D histogram | binning x, y in Spark | 57.6% of non-penalty shots come from inside the box |
| 5 Shot context | conversion by body part, pressure, defenders in cone | grouped conversion | no opponent in the cone: 44.1% scored, 3+ opponents: 4.5% (overall 9.5%). Headers convert 10.7% vs 9.4% (right foot), but only because they are taken close to goal: at equal distance the model gives headers less (coefficient −0.34) |
| 6 Passing by zone | completion % by pitch zone | 2-D binning of pass origins | heatmap of where passes start and how often they are completed (see the notebook chart) |
| 7 Goal timing, home advantage | goals per 15 min; home win % | gold `goal_timing`, `home_away` | the most goals come in 75–90+ (918 of 3,997); home teams win 41.3% (PL) to 48.2% (LL) |
| 8 What separates good teams | correlation with points | Spark `corr` | points vs xG difference r = 0.889; vs possession r = 0.639 |
| 9 Finishing | non-penalty goals − npxG | gold `player_season` | Suárez 40 goals (23.7 npxG), Higuaín 36, Ibrahimović 36, Kane 25 |
| 9b Model errors | test-set residuals | gold `xg_test_predictions` | where our model and the outcome disagree most (shown per shot in the notebook) |
| 10 Summary | printed from the numbers above | | |

**League comparison** (gold `league_comparison`, `analytics.league_comparison`):

| | PL | LL | SA | L1 |
|---|---:|---:|---:|---:|
| Goals per match | 2.70 | 2.74 | 2.58 | 2.52 |
| Shots per match | 26.1 | 24.1 | 26.3 | 23.4 |
| Conversion % | 10.0 | 11.1 | 9.5 | 10.4 |
| Pass completion % | 77.0 | 76.3 | 78.0 | 77.5 |
| Home win % | 41.3 | 48.2 | 46.1 | 42.4 |

**What it means in football.** Chance quality wins titles: the four champions (Leicester, Barcelona, Juventus,
PSG) are at or near the top of xG difference, but possession alone is a weaker guide. Home advantage is real
in every league. Late goals are common because tired defences and chasing teams open games up. Shooting from
distance is mostly wasteful: 25+ yd shots are 29% of non-penalty shots but score 2.3% of the time.

Note on xG in the EDA and dashboard: team and player xG in the gold tables (`team_season.xg`,
`player_season.npxg`) is **StatsBomb's xG** from the data, because it is the industry reference. Our own model
is evaluated against it on the xG Analytics page.

---

## F. Machine learning

### F.1 Expected goals (xG): `src/xg_model.py`
**What xG means.** The probability that a shot becomes a goal, given what was known when it was taken: where
it was taken from, the angle, how many defenders were in the way, body part, and so on. A team's xG is the sum over its
shots: how many goals its chances were worth on average.

**Why it is useful.** It separates chance creation from finishing luck, it predicts future goals better than
past goals, and it is the basis of modern scouting and match analysis.

**Target:** `label = is_goal` (1 = goal, 0 = no goal). Goal rate 9.6%, so the classes are imbalanced.

**Data:** 37,488 non-penalty shots (`model_frame`, line 69). Penalties are excluded because they are a
different situation with a near-constant conversion rate.

**Features** (`NUMERIC`, `BOOLEAN`, `CATEGORICAL`, lines 48–50):
* numeric: `distance`, `angle`, `opponents_in_cone`, `opponents_within_5y`, `gk_distance_to_goal`;
* boolean: `first_time`, `under_pressure`, `one_on_one`, `open_goal`;
* categorical: `body_group` (Head / Right / Left / Other), `technique`, `shot_type`, `play_pattern`.

**Deliberately excluded** (`EXCLUDED_DOC`): `statsbomb_xg` (the provider's own prediction, which would be
leakage; it is used only as a benchmark), and outcome and end location (known only after the shot).

**Train/test split by match** (`model_frame`): `is_test = abs(xxhash64(match_id)) % 5 == 0`, so about 20% of
*matches* form the test set: 29,980 training shots from 1,215 matches and 7,508 test shots from 302 matches.
`matches_in_both = 0` is checked with an `assert` (line 150) and shown on the dashboard. Why by match: shots in the
same match share players, score and weather. A random row split would let the model see the same match during
training and testing, which makes the results look better than they are.

**Preprocessing pipeline** (`feature_stages`, line 84): `StringIndexer → OneHotEncoder → Imputer (median, fitted
on training data only) → VectorAssembler → StandardScaler` (the scaler is used for logistic regression only). Being
inside the Pipeline, every step is fitted on the training folds only.

**Model training and selection** (`candidates` (97), `run` (136)):

| Model | Grid | Best parameters | CV AUC | Fit time |
|---|---|---|---:|---:|
| Logistic regression | regParam {0, 0.01, 0.1} × elasticNet {0, 0.5} | regParam 0, elasticNet 0.5 | 0.805 | 39 s |
| Random forest | numTrees {100, 200} × maxDepth {5, 8} × minInstances {5, 20} | 200 trees, depth 8, min 5 | 0.793 | 101 s |
| Gradient-boosted trees | maxDepth {3, 5} × stepSize {0.05, 0.1}, 60 iterations | depth 3, step 0.1 | 0.806 | 126 s |

`CrossValidator` with `foldCol="fold"` (3 folds, also from the match hash), so every validation fold contains
only unseen matches. The winner is the model with the **lowest test log loss**, because xG is used as a
probability, not as a yes/no decision.

**Evaluation metrics** (`prob_metrics`, line 114, computed in Spark on the test set):
* **ROC-AUC:** the probability that a random goal gets a higher xG than a random non-goal. 0.5 = random, 1 =
  perfect. It measures ranking.
* **PR-AUC:** area under precision-recall. More informative with rare positives; the baseline equals the
  goal rate (0.096).
* **Log loss:** the average of −[y·log p + (1−y)·log(1−p)]. It punishes confident wrong probabilities, and lower is
  better. It is the main metric for a probability model.
* **Brier score:** the mean of (p − y)². It measures probability accuracy (lower is better).
* **Calibration:** 10 bins of predicted probability vs the observed goal rate (`calibration`, line 129).

**Results on the 302 held-out matches** (`reports/model/xg_metrics_PL_LL_SA_L1.md`):

| Model | ROC-AUC | PR-AUC | Log loss | Brier |
|---|---:|---:|---:|---:|
| **Logistic regression (selected)** | **0.800** | 0.383 | **0.2564** | 0.0726 |
| Gradient-boosted trees | 0.801 | 0.387 | 0.2571 | 0.0725 |
| Random forest | 0.790 | 0.373 | 0.2658 | 0.0747 |
| Constant base rate | 0.500 | 0.096 | 0.3169 | 0.0870 |
| StatsBomb xG (benchmark) | 0.811 | 0.412 | 0.2503 | 0.0706 |

The calibration is good: for example, shots predicted at 0.042 scored 4.0% of the time, and shots predicted at 0.244
scored 26.6%. The mean predicted rate is 0.095 vs a real rate of 0.096. The strongest coefficients are distance
(−0.94), angle (+0.52), header (−0.34) and opponents in the cone (−0.31).

**Prediction process:** the saved pipeline (`data/processed/models/xg_PL_LL_SA_L1`) transforms a shot row,
and `vector_to_array("probability")[1]` gives the goal probability (`xg_pred`). The test predictions are in gold
`xg_test_predictions_PL_LL_SA_L1`.

**Limitations:** no tracking data (only freeze frames), so the goalkeeper's position and the shooter's
balance are partly missing. The selection between LR and GBT used test log loss (the two differ by 0.0007),
so the reported test score of the winner is very slightly optimistic. One season only. The Premier-League-only
run reached AUC 0.782, so more data helps.

### F.2 KMeans player clustering: `src/player_roles.py`
**What clustering is.** Grouping items so that items in a group are similar to each other, without labels.
KMeans puts k centre points in feature space and assigns each player to the nearest centre, moving the centres
until they settle.

**Why KMeans.** It is simple, fast, in Spark MLlib, and its centres are easy to interpret (an "average player" of
each group).

**Players:** outfield players with 900+ minutes, i.e. 1,251 players (`prepare`, line 40). Goalkeepers are
excluded.

**Features (11, per 90 minutes):** shots, npxG, key passes, progressive passes, pressures, interceptions,
ball recoveries, dribbles, clearances, carries, plus pass completion %.

**Scaling:** `StandardScaler(withMean=True, withStd=True)` (line 53). Without it, carries (dozens per 90) would
dominate shots (about 1 per 90).

**Choosing k** (`fit`, line 50): k = 3…8, each scored with the silhouette (`ClusteringEvaluator`, from −1 to 1;
higher means tighter and better-separated clusters). The scores are 0.407, 0.380, 0.358, 0.350, 0.317 and 0.294, so
**k = 3** is chosen.

**Clusters** (`describe`, line 67, labels each cluster by its three highest standardised centre values):

| Cluster | Players | Label from the data | Interpretation | Examples |
|---:|---:|---|---|---|
| 0 | 479 | high clearances, interceptions, pass completion | defenders | Wes Morgan, Toby Alderweireld |
| 1 | 481 | high ball recoveries, carries, pressures | midfield ball-winners and wide players | Darren Fletcher, Djibril Sidibé |
| 2 | 291 | high npxG, shots, dribbles | attackers | Harry Kane, Jamie Vardy, Romelu Lukaku |

**Limitations:** a silhouette of 0.41 means the groups overlap (football roles are a spectrum). k = 3 is broad,
and it is also the smallest k tested. The players are from one season, and per-90 values are noisy just above 900 minutes.

---

## G. Dashboard (`dashboard/`)

**Start:** `.\.venv\Scripts\python.exe -m streamlit run dashboard\app.py` → http://localhost:8501.

**How it gets data.** `gold_data.read_gold` (`dashboard/gold_data.py:26`) reads a gold Parquet folder with
`pandas.read_parquet`; reports are JSON (`model_reports`, `quality_reports`, `missing_reports`,
`role_reports`). Loads are cached with `st.cache_data` (`app.py:54-93`). The dashboard does not start Spark
and makes no web requests. Findings are computed at run time (`gold_data.insights`, line 143).

**Shared controls:** the sidebar page menu (`app.py:127`) and the "Leagues in view" multiselect (line 129),
which filters every page. Styling is in `dashboard/theme.py` (colours, CSS, Plotly template, cards), crests and
flags in `dashboard/clubs.py`, and the pitch drawing in `dashboard/pitch.py`.

| Page | Function | Purpose | KPIs | Charts | Filters and interactions | Data |
|---|---|---|---|---|---|---|
| 🏟️ Overview | `page_overview` (155) | title, description, season at a glance | matches, goals, goals/gm, shots/gm, conversion, pass accuracy | league cards, league comparison bars, goal timing, home advantage, key findings | sidebar leagues | `league_comparison`, `league_table`, `player_season`, `home_away`, `goal_timing`, `team_season`, `shot_zones` |
| 🏆 Leagues & Teams | `page_leagues` (253) | standings and the title race | matches, goals, champion, best xGD, title margin | table with crests and xG columns, goals vs xG, xG difference vs points (r), head to head, points race, pass network | league radio, team A/B, teams and metric for the progression, pass-network team | `league_table`, `team_season`, `team_form`, `pass_network` |
| 🔎 Scouting Center | `page_players` (416) | find, rank and compare players | per player shots, goals, xG | top 15 bar, percentile scouting profile, KMeans role scatter and centre heatmap, shot map | position group, team, metric, minutes, search; players 1 and 2; role axes; shot-map player | `player_season`, `player_roles_*`, `shots_map` |
| ⚽ Match Center | `page_matches` (578) | any match in detail | scoreboard with xG line | team stat comparison, shot map, xG race | league, team, match | `team_match_stats`, `shots_map` |
| 🎯 xG Analytics | `page_xg` (669) | our model | best model, ROC-AUC, log loss, Brier, test shots, leaked matches | method, model comparison, calibration, feature effects, our xG vs StatsBomb | model run | `reports/model/xg_metrics_*.json`, `xg_calibration_*`, `xg_test_predictions_*` |
| 🧪 Data Quality | `page_quality` (794) | cleaning, measured | events, matches, duplicates, mismatches, names fixed, no-frame shots | validation grid (must be 0), cleaning rules per 100k events, missing-values heatmap | report radio | `reports/data_quality_*.json`, `missing_values_*.json` |
| 💡 Findings | `page_findings` (891) | conclusions from the data | — | finding cards; xG difference vs points; conversion by distance; goals − xG gaps | sidebar leagues | gold tables and xG report |

**What to explain in the defense:** the dashboard only reads Spark's output (separation of heavy processing
from presentation); every number can be traced to a gold table or report; findings recompute with the
filter; leaked matches = 0; and crests are local files with an initials fallback.

---

## H. Findings and conclusion

**Most important discoveries**
1. **Chance quality explains the table:** points vs xG difference r = 0.889, much more than possession
   (0.639).
2. **Home advantage is real in all four leagues:** home teams win 41.3–48.2% and away teams 27.6–30.5%; home sides also
   have more xG (for example La Liga 1.47 vs 1.11 per match).
3. **Goals come late:** the 75–90+ minute block has the most goals (918 of 3,997, 23%).
4. **Distance and defenders decide shots:** conversion falls from 44.7% (0–6 yd) to 2.3% (25+ yd); with no
   opponent in the cone, 44.1% are scored.
5. **Our xG model** (logistic regression) reaches ROC-AUC 0.800 and log loss 0.256 on unseen matches,
   within 0.011 AUC of StatsBomb's commercial model, and is well calibrated.
6. **Three broad player roles** come out of the data without labels: defenders, ball-winners and attackers.
7. **Data quality:** 0 duplicates and 0 score mismatches; one real problem was found and fixed (Ligue 1 team
   names, 33,947 rows).

**Practical insights:** judge teams by xG difference rather than by possession; shots from distance are
low-value; finishing above xG (Suárez scored 37 non-penalty goals from 23.7 npxG, +13.3) is rare and valuable for scouting.

**What the project demonstrates:** a complete, reproducible Big Data pipeline with Spark, from raw nested
JSON to validated tables, two properly evaluated MLlib models and an interactive dashboard, with 118 tests.

**Limitations:** one season; event data only; three Ligue 1 matches missing; local mode (single machine); the
StatsBomb xG used in team tables is a black box; KMeans roles are broad.

**Future work:** more seasons (form, player development); tracking data; possession-value models (xT);
Spark on a real cluster; a probability-calibrated GBT; finer roles (k by position group).

**Conclusion:** Spark made it practical to process a full season of four leagues on one laptop. Measured
cleaning gave trustworthy tables, and the analysis confirms with data that chance quality, not possession,
wins leagues. The xG model shows that a transparent model on well-engineered features gets close to a
commercial one.

---

## I. Repository map and technical reference

```
Football.Spark.Analytics/
├── src/                      Spark pipeline
│   ├── config.py             leagues, paths, pitch constants
│   ├── utils.py              get_spark, load_schema, logging
│   ├── bronze.py             raw JSON → bronze Parquet
│   ├── clean.py              bronze → silver + quality report
│   ├── analytics.py          silver → 11 gold tables (Spark SQL, windows)
│   ├── xg_model.py           MLlib xG model
│   ├── player_roles.py       MLlib KMeans
│   ├── schemas/              stored JSON schemas (events, lineups, matches)
│   └── ingestion.py, transformations.py, streaming.py, ml_pipeline.py   original baseline project (not in the pipeline)
├── scripts/                  download_statsbomb.py, run_windows.ps1, setup_env.ps1, benchmarks.py,
│                             build_eda_notebook.py, fetch_crests.py, make_ca_bundle.py
├── dashboard/                app.py, gold_data.py, theme.py, clubs.py, pitch.py, assets/crests/
├── notebooks/02_eda.ipynb    EDA
├── tests/                    14 test files, 118 tests
├── reports/                  data quality, missing values, model metrics, Spark plan, benchmarks (committed)
├── report/REPORT.md          final report; report/figures/ dashboard screenshots
├── presentation/             slides and demo script
├── docs/                     this guide and the other defense documents
└── data/                     raw / processed (git-ignored, built by the pipeline)
```

| Requirement | Path | Function / section (line) | What it does | How to run or test |
|---|---|---|---|---|
| Dataset source | `scripts/download_statsbomb.py` | `main` (81), `fetch` (43) | downloads 3,038 files | `python scripts/download_statsbomb.py --leagues PL LL SA L1` |
| Leagues and paths | `src/config.py` | `LEAGUES` (31), `resolve_leagues` (47) | one place for ids and paths | — |
| SparkSession | `src/utils.py` | `get_spark` (15) | local session and settings | every stage |
| JSON → Parquet | `src/bronze.py` | `read_matches` (52), `read_per_match` (64), `write` (102) | stored schemas, broadcast join, partitioned write | `python src/bronze.py --leagues PL LL SA L1`; `tests/test_bronze.py` |
| Cleaning rules | `src/clean.py` | `clean_events` (123), `dedupe_events` (71), `standardise_team_names` (107) | R1–R10 | `tests/test_clean.py` |
| Missing values | `src/clean.py` | `missing_values` (392), `MISSING_COLUMNS` (280) | null counts per league | `reports/missing_values_PL_LL_SA_L1.json` |
| Validation | `src/clean.py` | `score_mismatches` (299), `quality_report` (315) | R9 and all checks per league | `reports/data_quality_PL_LL_SA_L1.md` |
| Shot features | `src/clean.py` | `build_shots` (160), `_in_cone_expr` (148) | geometry + higher-order functions | `tests/test_clean.py` |
| Spark SQL | `src/analytics.py` | `league_table` (55), `home_away` (133), `league_comparison` (154) | temp views + SQL | `tests/test_analytics.py::test_league_table_points_and_rank` |
| Window functions | `src/analytics.py` | `team_form` (103), `team_match_stats` (76) | cumulative, rolling, rank | `tests/test_analytics.py` |
| Joins | `src/analytics.py` | `player_season` (187), `shots_map` (249) | multi-table, broadcast | `reports/spark_plans/` |
| Gold write | `src/analytics.py` | `write_gold` (273), `run` (279) | 11 tables, cache, plan export | `python src/analytics.py --leagues PL LL SA L1` |
| xG model | `src/xg_model.py` | `model_frame` (69), `feature_stages` (84), `candidates` (97), `prob_metrics` (114), `run` (136) | split, pipeline, CV, metrics | `python src/xg_model.py --leagues PL LL SA L1`; `tests/test_xg_model.py` |
| KMeans | `src/player_roles.py` | `prepare` (40), `fit` (50), `describe` (67) | scaling, k by silhouette, labels | `python src/player_roles.py --leagues PL LL SA L1`; `tests/test_player_roles.py` |
| EDA | `notebooks/02_eda.ipynb` | sections 1–10 | patterns | `jupyter nbconvert --to notebook --execute --inplace notebooks\02_eda.ipynb` |
| Dashboard | `dashboard/app.py` | `page_*` (155–891) | 7 pages | `streamlit run dashboard\app.py`; `tests/test_dashboard_app.py` |
| Dashboard data | `dashboard/gold_data.py` | `read_gold` (26), `insights` (143) | reading and findings | `tests/test_dashboard.py` |
| Crests | `dashboard/clubs.py`, `scripts/fetch_crests.py` | `crest_uri` (120) | local crest or initials | `tests/test_fetch_crests.py` |
| Benchmarks | `scripts/benchmarks.py` | — | JSON vs Parquet, joins, cache | `reports/benchmarks.md` |
| Full pipeline | `scripts/run_windows.ps1` | — | all stages in order | `.\scripts\run_windows.ps1 -Leagues PL,LL,SA,L1` |
| Tests | `tests/` | 14 files | 118 tests | `python -m pytest -q` |

Related documents: `docs/FINAL_DEMO_GUIDE.md` (demo), `docs/TEAM_TASK_DISTRIBUTION.md` (who owns what),
`docs/INDIVIDUAL_DEFENSE_PREPARATION.md` (questions), `docs/REQUIREMENTS_TRACEABILITY.md` (rubric mapping),
`docs/ARCHITECTURE.md` (shorter technical summary), `report/REPORT.md` (the report).
