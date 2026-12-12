# Football Event Analytics at Scale with PySpark
### Big Data course project – Final report

| | |
|---|---|
| Team | _Name 1, Name 2, Name 3, Name 4, Name 5, Name 6_ (fill in) |
| Course / instructor | _…_ (fill in) |
| Date | December 2026 |
| Repository | https://github.com/nagham245/Football.Spark.Analytics |
| Dashboard | Run locally: `streamlit run dashboard/app.py` (see README) |

Every number in this report comes from our own pipeline run. The file that holds each number is named next to it; all of them are in `reports/` or produced by `notebooks/02_eda.ipynb`. The reference run used Spark local mode on 4 cores with 16 GB RAM (PySpark 4.0.5, Java 17, Python 3.13).

---

## 1. Problem

Professional football is now recorded event by event: every pass, carry, pressure and shot is logged with pitch coordinates, and for each shot the positions of the surrounding players are stored. One season of one league is over a million events in hundreds of nested JSON files. We ask what this data can tell us about team and player performance, and whether we can turn it into a model of chance quality (expected goals, xG) without leaking information from after the shot.

This matters to analysts, coaches and scouts, who use xG and similar metrics to judge performance beyond the scoreline, and it is a genuine big-data problem: 3,038 nested JSON files (4.3 GB), 5.3 million events, and several tables (events, matches, lineups) that have to be joined and aggregated.

**Objectives**

1. Ingest, clean and validate the complete 2015/16 season of four leagues with Spark, keeping the raw data untouched.
2. Measure home advantage in goals and xG in each league.
3. Find which team and player metrics explain points and goals, including over- and under-performance against xG.
4. Build a leakage-free xG model with Spark MLlib, evaluate it on unseen matches and compare it with StatsBomb's commercial xG.
5. Discover player roles from per-90 actions with clustering.
6. Present the results in an interactive dashboard.

## 2. Dataset

| Item | Value |
|---|---|
| Source | StatsBomb Open Data – https://github.com/statsbomb/open-data |
| License / terms | StatsBomb Open Data user agreement; attribution to StatsBomb required (done in README, data/README.md, dashboard, slides) |
| Competitions used | 2015/16 (season 27): Premier League (comp 2), La Liga (11), Serie A (12), Ligue 1 (7) |
| Matches | 1,517 (380 + 380 + 380 + 377; three Ligue 1 matches are not in the open data) |
| Tables | events (one JSON file per match), lineups (one per match), matches (one per competition) |
| Raw size on disk | 4.3 GB of JSON (Premier League alone 1.1 GB) |
| Rows after ingestion | 5,321,459 events; 3,034 team lineups |
| Shots / passes | 37,888 shots (37,488 non-penalty) / 1,481,813 passes |

Events per league: Premier League 1,313,773; La Liga 1,295,354; Serie A 1,353,739; Ligue 1 1,358,593 (`notebooks/02_eda.ipynb`, section 1).

Each event has a type (Pass, Shot, Carry, Pressure, …), timestamp, team, player, location on a 120 × 80 pitch, possession information and type-specific nested fields (for shots: outcome, body part, technique, StatsBomb xG and a freeze frame of all visible players). The full stored schemas are in `src/schemas/`.

**Limitations of the data:** event data only (no continuous tracking of off-ball players, except the shot freeze frames); one season; definitions are StatsBomb's; Ligue 1 lacks three matches, so six Ligue 1 teams have 37 instead of 38 matches.

## 3. Methodology

```
StatsBomb JSON ──download──▶ data/raw (never modified)
   ──bronze.py──▶ bronze Parquet (explicit schemas, partitioned by competition/season)
   ──clean.py───▶ silver: events, shots, passes, matches, player_minutes + data-quality report
   ──analytics.py▶ gold: 11 aggregated tables (Spark SQL, windows, joins)
   ──xg_model.py─▶ MLlib xG model, metrics, calibration, test predictions
   ──player_roles.py▶ MLlib KMeans roles
gold ──▶ Streamlit dashboard and EDA notebook
```
_Figure 1 – Pipeline (medallion layout). Each stage is a standalone script with `--leagues`; `scripts/run_windows.ps1` runs them in order._

### 3.1 Ingestion (`src/bronze.py`)
- `spark.read.schema(...).option("multiLine", True).json(...)` over all event and lineup files. The schemas were inferred once from all Premier League files plus samples of the other leagues and stored as JSON, so no inference pass is needed and types are stable.
- `match_id` is extracted from the file name with `input_file_name()` and a regular expression, then the events are joined (broadcast) to the match keys, which adds `competition_id`, `season_id` and the league name.
- A schema-drift check samples files and lists any leaf field missing from the stored schema: none for any league.
- Output: Parquet partitioned by `competition_id/season_id` (590 MB for 5.3 M events, from 4.3 GB of JSON).

### 3.2 Cleaning and preprocessing (`src/clean.py`)
All counts are from `reports/data_quality_PL_LL_SA_L1.md`, which reports every check per league.

| Rule | Check | PL | LL | SA | L1 | Decision and reason |
|---|---|---:|---:|---:|---:|---|
| R1 | Duplicate event `id` | 0 | 0 | 0 | 0 | Would keep the first; checked first so the costly window only runs if needed |
| – | Duplicate match ids / duplicate team lineups | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | Validation |
| R2 | Location outside the 120 × 80 pitch | 3 | 9 | 1 | 2 | Clipped to the boundary and flagged |
| R3 | Negative duration | 2 | 2 | 0 | 1 | Set to null and flagged |
| R4 | Pass outcome null | 282,379 | 276,763 | 289,296 | 288,249 | StatsBomb records completed passes with no outcome: recoded to "Complete" |
| R5 | Pass outcome "Unknown" | 1,961 | 2,465 | 2,699 | 2,495 | Kept, excluded from completion rates |
| R6 | `under_pressure` null → true count | 279,690 | 265,717 | 286,841 | 292,141 | Null means "not flagged": recoded to false |
| R7 | Events without a player (system events) | 4,737 | 4,853 | 5,309 | 5,494 | Kept in events, excluded from player statistics |
| R8 | Shots without a freeze frame | 73 | 81 | 117 | 83 | All penalties; features null; penalties are excluded from the xG model |
| R9 | Goals in the event stream vs final score | 0 | 0 | 0 | 0 | Validation: shot goals + own goals must equal the score |
| R10 | Same team id, different team name (event rows) | 0 | 0 | 0 | 33,947 | Found by R9 when adding Ligue 1 (14 mismatching matches): Marseille and Caen are spelled two ways. Names now come from the matches file by team id |

**Missing values.** The report also lists nulls per column and league. Most are structural: events without a
location are non-spatial events such as substitutions (PL 8,077, LL 9,182, SA 10,078, L1 10,123; kept null);
a quarter of events have no duration because they are instantaneous; 4–10% of passes have no recipient
because they did not reach a team-mate; freeze-frame features are null for penalties and imputed with the
training median inside the xG pipeline. Referee is missing for 19 La Liga and 30 Ligue 1 matches and stadium
for 5 Ligue 1 matches; neither is used in the analysis.

**A bug our checks found.** Spark's `greatest`/`least` skip nulls, so the clipping in R2 silently turned the
37,460 missing locations into (0, 0) and the report claimed 0 events without a location. Clipping now keeps
nulls (test `test_missing_location_stays_null`). Shots and passes always have a location, so no gold table and
no model input changed.

The silver layer also builds:
- **Shots** with geometry (distance and angle to goal) and freeze-frame features: opponents inside the shooter–post–post triangle, opponents within 5 yards, goalkeeper distance to goal. These use Spark higher-order functions (`filter`, `transform`, `try_element_at`) on the nested freeze-frame array, so no data leaves the JVM.
- **Passes** with completion, progressive passes (end at most 75% of the start distance to goal), crosses, through balls, switches, shot and goal assists.
- **Player minutes** from lineup position spells ("MM:SS" from/to); a spell with no end lasts to the match's last event. In the Premier League, minutes per team-match average 1,038 (11 players × ~94 minutes), a sanity check that the spells are right.

### 3.3 Analysis questions (`src/analytics.py`)

| Question | Gold table | Spark technique |
|---|---|---|
| Q1 League tables and validation | `league_table` | Spark SQL, `RANK() OVER (PARTITION BY league ORDER BY points, GD, GF)` |
| Q2 Home advantage in goals, xG, shots, possession | `home_away`, `team_match_stats` | joins of matches with per-team shot and pass aggregates; possession as a window share of events |
| Q3 Season form | `team_form` | window frames: cumulative points, 5-match rolling points and xG difference, position after each matchweek |
| Q4 Team strength and style | `team_season` | aggregation of `team_match_stats` |
| Q5 Player output per 90 and finishing vs xG | `player_season` | join of events with player minutes, per-90 rates |
| Q6 Goal timing, shot zones, shot map, pass networks | `goal_timing`, `shot_zones`, `shots_map`, `pass_network` | bucketing, broadcast joins, grouping by passer and recipient |
| Q7 League comparison | `league_comparison` | Spark SQL |

### 3.4 Modelling

**Expected goals (`src/xg_model.py`)**
- Target: non-penalty shot is a goal (1) or not (0). Penalties are a different situation with a near-constant conversion rate.
- Features, all known at the moment of the shot: distance, angle, opponents in the shooting cone, opponents within 5 yards, goalkeeper distance to goal, first time, under pressure, one-on-one, open goal, body part group, technique, shot type, play pattern.
- Excluded on purpose: StatsBomb's own xG (it is the provider's prediction, so using it would be target leakage; it is kept as a benchmark), and the outcome, end location and goalkeeper action (known only after the shot).
- Split by **match**: `abs(xxhash64(match_id)) % 5 == 0` puts about 20% of matches in the test set, and no match is in both sets. Cross-validation folds are also built from the match hash and passed as `foldCol`, so tuning never sees the same match on both sides.
- Pipeline: StringIndexer → OneHotEncoder → Imputer (median, fitted on training data) → VectorAssembler → StandardScaler (logistic regression only) → classifier.
- Algorithms: Logistic Regression (regParam × elasticNet grid), Random Forest (trees × depth × min instances), Gradient-Boosted Trees (depth × step size, 60 iterations), each tuned with `CrossValidator` (3 match-based folds, AUC).
- Metrics on the held-out matches: ROC-AUC, PR-AUC, log loss, Brier score and a 10-bin calibration table. The best model is chosen by log loss because xG is used as a probability.

**Player roles (`src/player_roles.py`)**
- Outfield players with at least 900 minutes; eleven per-90 features (shots, npxG, key passes, progressive passes, pressures, interceptions, ball recoveries, dribbles, clearances, carries, pass completion).
- StandardScaler, KMeans for k = 3…8, k chosen by the silhouette score (`ClusteringEvaluator`). Clusters are labelled automatically by the features whose standardised centroid is highest, so the labels come from the data.

## 4. Spark usage

| Spark feature | Where in our code | Why we used it |
|---|---|---|
| Multi-line JSON read with explicit schema, `input_file_name()` | `src/bronze.py` | Read 3,038 nested files in parallel without an inference pass; derive the match key |
| DataFrame API: filter, select, groupBy, agg, struct and array functions | all stages | Cleaning and feature engineering at 5.3 M rows without leaving the JVM |
| Higher-order functions on arrays (`filter`, `transform`, SQL lambdas) | `src/clean.py` | Freeze-frame features per shot (point-in-triangle test, goalkeeper position) |
| Spark SQL on temp views | `src/analytics.py` | League tables, home/away, league comparison |
| Joins: events × matches × lineups; broadcast hints | `src/bronze.py`, `src/clean.py`, `src/analytics.py` | Attach match context and minutes; small dimension tables are broadcast |
| Window functions | `src/analytics.py`, `src/clean.py` | Rankings, cumulative and 5-match rolling form, possession shares, longest position spell |
| Partitioning (`partitionBy`, dynamic overwrite, shuffle partitions = 8) | `src/bronze.py`, `src/utils.py` | Partition pruning per league; sensible shuffle size for a laptop |
| Caching | `src/player_roles.py`, `src/clean.py`, benchmark | Re-used inputs (KMeans over six values of k, team-name map) |
| MLlib Pipeline, CrossValidator with `foldCol`, ClusteringEvaluator | `src/xg_model.py`, `src/player_roles.py` | Leakage-free tuning and evaluation |

**Lazy evaluation.** In `bronze.py`, reading, the regular expression on `input_file_name()`, the broadcast join and the column selection are only a plan; nothing is read until the `write.parquet(...)` action. The same is true of every gold table: `analytics.py` builds each DataFrame and the work happens once, at the write.

**Execution plan.** `reports/spark_plans/shots_x_matches_join.txt` (written by `analytics.py`) shows the join of shots with matches:

```
+- BroadcastHashJoin [match_id], [match_id], Inner, BuildRight, false
   +- BroadcastExchange HashedRelationBroadcastMode(...)
...  PartitionFilters: [competition_id IN (2,11,12,7)], PushedFilters: [IsNotNull(match_id)]
```
The small matches table is broadcast, so the large shots side is not shuffled, and the league filter is pushed down to Parquet partitions.

**Performance experiments** (`scripts/benchmarks.py`, `reports/benchmarks.md`, best of 3 runs):

| Experiment | Time (s) | Notes |
|---|---:|---|
| Count Premier League events by type from raw JSON (380 files) | 3.16 | Parses all nested JSON |
| Same count from bronze Parquet | 0.43 | 7× faster: column pruning and partition filter |
| passes × matches join, broadcast hash join | 0.44 | No shuffle of 1.48 M passes |
| Same join, forced sort-merge | 0.60 | Both sides shuffled and sorted |
| 3 aggregations on 1.48 M pass events, no cache | 0.90 | Each action re-reads Parquet |
| Same after `cache()` | 0.43 | Re-use from memory |

Full pipeline on four leagues: bronze 84 s, clean 46 s, analytics 30 s, xG model 283 s, player roles 24 s.

**Environment.** Spark local mode `local[*]`, driver memory 4 GB, 8 shuffle partitions, UTC session time zone; PySpark 4.0.5, Java 17, Python 3.13. The target Windows machine (Windows 10, i7-8850H, 16 GB) uses Temurin JDK 17 and `winutils.exe`/`hadoop.dll` built from the Apache Hadoop 3.4.1 source release.

## 5. Results

### 5.1 Exploratory findings
Figures are in `reports/figures/` (from `notebooks/02_eda.ipynb`).

1. **Home advantage is present in every league.** Home teams win 41.3% (Premier League), 42.4% (Ligue 1), 46.1% (Serie A) and 48.2% (La Liga) of matches; away teams 27.6–30.5%. It is not just luck: home teams also create more xG (La Liga 1.47 vs 1.11 per match, Ligue 1 1.34 vs 0.99) and take more shots (`gold/home_away`, `goal_timing_home_advantage.png`).
2. **Chance quality, not possession, wins points.** Across the 80 team-seasons, points correlate with xG difference at r = 0.89, with xG for at 0.79, and with possession at only 0.64 (`team_points_correlations.png`). Within the Premier League the gap is larger (0.90 vs 0.45): Leicester won the title with 42.9% average possession, the third-lowest in the league.
3. **Distance and defenders dominate shot success.** Non-penalty conversion falls from 42% at 3–6 yards to 3.5% at 39–42 yards; 58% of shots are taken inside the box. With no opponent between shooter and goal, 44.1% of shots are scored; with three or more, 4.5% (`shot_distance_conversion.png`, `opponents_in_cone.png`).
4. **Goals come late.** In all four leagues the last interval (75 minutes to the end, including stoppage time) has the most goals (`goal_timing_home_advantage.png`).
5. **Finishing above xG is rare and concentrated.** Among players with 900+ minutes, the largest non-penalty over-performance in the Premier League is Sergio Agüero (+6.2 goals vs npxG); the elite attacks of Real Madrid (+29 goals vs xG) and Barcelona (+21) also outscored their chances (`notebooks/02_eda.ipynb`, sections 8–9).

### 5.2 League table check
Our Spark SQL tables (`gold/league_table`) match the official 2015/16 final tables:

| League | Champion (points) | Runner-up | Bottom | Top scorer in our data |
|---|---|---|---|---|
| Premier League | Leicester City (81) | Arsenal (71) | Aston Villa (17) | Harry Kane 25 |
| La Liga | Barcelona (91) | Real Madrid (90) | Levante (32) | Luis Suárez 40 |
| Serie A | Juventus (91) | Napoli (82) | Hellas Verona (28) | Gonzalo Higuaín 36 |
| Ligue 1 | Paris Saint-Germain (93*) | Lyon (65) | Troyes (18) | Zlatan Ibrahimović 36* |

\* From 377 published matches; PSG finished with 96 points and Ibrahimović with 38 goals in the full season. The missing matches explain the difference.

### 5.3 xG model results
Four leagues, 37,488 non-penalty shots: training 29,980 shots from 1,215 matches, test 7,508 shots from 302 other matches (`reports/model/xg_metrics_PL_LL_SA_L1.md`).

| Model | ROC-AUC | PR-AUC | Log loss | Brier | CV AUC | Train time |
|---|---:|---:|---:|---:|---:|---:|
| Logistic Regression (best by log loss) | 0.800 | 0.383 | 0.2564 | 0.0726 | 0.805 | 39 s |
| Random Forest | 0.790 | 0.373 | 0.2658 | 0.0747 | 0.793 | 101 s |
| Gradient-Boosted Trees | 0.801 | 0.387 | 0.2571 | 0.0725 | 0.806 | 126 s |
| Constant base rate | 0.500 | 0.096 | 0.3169 | 0.0870 | — | — |
| StatsBomb xG (benchmark) | 0.811 | 0.412 | 0.2503 | 0.0706 | — | — |

- All three models clearly beat the base-rate baseline (log loss 0.256 vs 0.317) and get within 0.01 AUC of StatsBomb's commercial model, which uses information not in the open data. Logistic regression and GBT are practically tied; logistic regression wins on log loss and is simpler to explain.
- **More data helps.** Trained on the Premier League alone (9,817 shots, `reports/model/xg_metrics_PL.md`) the best model (GBT) reached AUC 0.782 and log loss 0.281 against StatsBomb's 0.807 / 0.265 on the same shots.
- **Calibration** (10 bins): predicted and observed goal rates agree closely where most shots are (bin 0: 0.042 vs 0.040; bin 1: 0.140 vs 0.155; bin 2: 0.244 vs 0.266). High-probability bins hold few shots (11–47), so their deviations are noisy.
- **Most influential features** (standardised logistic coefficients): distance (−0.94), angle (+0.52), header (−0.34), opponents in the cone (−0.31), goalkeeper distance from goal (+0.25).
- **Error analysis** (`notebooks/02_eda.ipynb`, section 9b): the model is well calibrated by shot type (open-play right foot: predicted 0.095 vs observed 0.093; headers 0.108 vs 0.107). Its biggest misses are long-range goals from 24–32 yards with two or more defenders in the way, which it rates at 1–2%; StatsBomb rates them similarly low, so these are genuinely unlikely goals rather than a model fault.

### 5.4 Clustering results
`reports/model/player_roles_PL_LL_SA_L1.md`: 1,251 outfield players with 900+ minutes.

| k | 3 | 4 | 5 | 6 | 7 | 8 |
|---|---:|---:|---:|---:|---:|---:|
| Silhouette | **0.407** | 0.380 | 0.358 | 0.350 | 0.317 | 0.294 |

| Cluster (data-driven label) | Players | Most-played examples |
|---|---:|---|
| High clearances, interceptions, pass completion (defenders) | 479 | Wes Morgan, Toby Alderweireld, Craig Dawson |
| High ball recoveries, carries, pressures (ball-winning midfielders, full-backs) | 481 | Andrew Surman, Nampalys Mendy, Djibril Sidibé |
| High npxG, shots, dribbles (attackers) | 291 | Harry Kane, Jamie Vardy, Romelu Lukaku |

On the Premier League alone the best k is 4 (silhouette 0.389) and a fourth group of creators appears (key passes, dribbles, carries: Özil, Barkley, Wijnaldum). Silhouette values around 0.4 mean the roles overlap; players form a continuum rather than sharply separated types.

## 6. Dashboard

`dashboard/app.py` (Streamlit) is styled like a football broadcast / scouting product (deep navy, pitch green,
lime accents, scoreboard header, player cards) and aimed at an analyst, coach or student who wants to explore
the season without code. It reads only the gold tables and reports, never starts Spark and needs no internet
connection, so it opens in seconds. Every page credits StatsBomb and states that the data is historical.

![Overview](figures/dashboard_overview.png)
_Figure 2 – Overview: identity, KPIs, league cards, league comparison._

| Page | Content | Source tables |
|---|---|---|
| Overview | KPIs, league cards (champion, top scorer), comparison bars, goal timing, home advantage, headline findings | `league_comparison`, `league_table`, `player_season`, `goal_timing`, `home_away` |
| Leagues & Teams | Table with xG, goals vs xG, xG difference vs points, team comparison, season progression, pass network | `league_table`, `team_season`, `team_form`, `pass_network` |
| Scouting Center | Search and filters, top-player cards, rankings, percentile profiles and comparison, KMeans roles, shot maps | `player_season`, `player_roles_*`, `shots_map` |
| Match Center | Scoreboard, team stats, shot map, cumulative xG race, shot list | `team_match_stats`, `shots_map` |
| xG Analytics | Method, model comparison, calibration, coefficients, our xG vs StatsBomb | `reports/model`, `xg_calibration_*`, `xg_test_predictions_*` |
| Data Quality | Must-be-zero checks and every rule per league, normalised comparison, missing-value heatmap | `reports/data_quality_*`, `reports/missing_values_*` |
| Findings | Statements computed from the data at run time, with supporting charts | gold tables |

![Match Center](figures/dashboard_match.png)
_Figure 3 – Match Center: scoreboard, mirrored team statistics, shot map and xG race._

![xG Analytics](figures/dashboard_model.png)
_Figure 4 – xG Analytics: method, metrics and model comparison._

![Data Quality](figures/dashboard_quality.png)
_Figure 5 – Data Quality: per-league validation checks._

Run: `.\.venv\Scripts\python.exe -m streamlit run dashboard\app.py` after the pipeline. Automated render
tests (`tests/test_dashboard.py`, `tests/test_dashboard_app.py`) open every page, every league and the empty
states.

## 7. Conclusion

- **Objective 1:** 1,517 matches and 5.3 M events ingested and cleaned with Spark; ten cleaning rules counted per league; scores and league tables validated (0 mismatches after fixing a team-name inconsistency our checks discovered).
- **Objective 2:** home advantage exists in all four leagues (home win share 41–48%, away 28–31%) and is visible in xG, so it reflects better chances, not only luck.
- **Objective 3:** points follow xG difference (r = 0.89) far more than possession (r = 0.64); a few elite teams and players finish well above their xG.
- **Objective 4:** a leakage-free MLlib xG model reaches test AUC 0.800 and log loss 0.256 on unseen matches, within 0.01 AUC of StatsBomb's model, and is well calibrated.
- **Objective 5:** KMeans finds three broad roles (defenders, ball-winners, attackers) across four leagues, four in the Premier League; silhouette ≈ 0.4 shows roles overlap.
- **Objective 6:** a seven-page, football-themed dashboard presents all of the above with filters, scouting profiles and a match centre.

**Limitations.** One season; event data only (no off-ball tracking apart from shot freeze frames); three Ligue 1 matches missing; Spark ran in local mode, so the "cluster" is one laptop; the xG model does not know the shooter's skill or the exact goalkeeper stance.

**Future work.** More seasons for trend analysis; StatsBomb 360 data for off-ball features; player-level random effects in xG; Delta Lake tables and a scheduled pipeline; a cluster deployment to test scaling beyond one machine.

## 8. Original work and what we changed

This project builds on **[soccer-spark-analysis](https://github.com/Senaye2003/soccer-spark-analysis)** by Senaye2003 (MIT License), via the team copy aaaah969/football-spark-analytics. We kept its module structure and query style; its original modules remain in `src/` as a baseline (`make baseline`). Every change is listed in `WHAT_WE_CHANGED.md`.

| Area | Original | Our version |
|---|---|---|
| Data | La Liga 2020/21, 35 matches (Barcelona only), 139 k events | Four complete 2015/16 leagues, 1,517 matches, 5.3 M events |
| Ingestion | statsbombpy + pandas on the driver, then Spark | Native Spark JSON read with stored schemas, partitioned Parquet |
| Cleaning | Type coercion, missing minutes set to 0 | Ten counted rules, freeze-frame features, player minutes from lineups, data-quality report |
| Spark SQL / joins | One join (goals × matches) | Spark SQL views, window functions, broadcast joins across events, matches and lineups |
| ML | Logistic regression using StatsBomb xG as a feature, random shot split | Three tuned models without leakage, match-based split and folds, calibration; plus KMeans roles |
| Dashboard | None | Seven-page Streamlit dashboard |
| Tests | 3 test files | Tests for every stage and every dashboard page; CI on Python 3.13 |

## 9. Team contributions
| Member | Role | Main contributions |
|---|---|---|
| _…_ | Data & cleaning | _…_ |
| _…_ | Spark engineering | _…_ |
| _…_ | EDA & visualisation | _…_ |
| _…_ | Modelling | _…_ |
| _…_ | Dashboard | _…_ |
| _…_ | Report, QA, presentation | _…_ |

_Implementation was AI-assisted (Claude); the team reviewed and is responsible for the code and the results._

## References
1. StatsBomb Open Data. https://github.com/statsbomb/open-data
2. Senaye2003, *soccer-spark-analysis* (MIT). https://github.com/Senaye2003/soccer-spark-analysis
3. Apache Spark 4.0 documentation: Spark SQL, MLlib. https://spark.apache.org/docs/4.0.0/

## Appendix
- **A. How to run:** see the README section "Run it on Windows". Short version: `. .\scripts\setup_env.ps1`, then `.\scripts\run_windows.ps1 -Leagues PL,LL,SA,L1`, then `streamlit run dashboard\app.py`.
- **B. Schemas:** `src/schemas/events_schema.json`, `lineups_schema.json`, `matches_schema.json`; silver columns are listed in the docstring of `src/clean.py`.
- **C. Extra outputs:** `reports/data_quality_*.md`, `reports/model/*.md`, `reports/benchmarks.md`, `reports/figures/*.png`, `notebooks/02_eda.ipynb`.
