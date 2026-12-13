# Defense preparation guide

> For the final defense use [`FINAL_DEMO_GUIDE.md`](FINAL_DEMO_GUIDE.md), [`PROJECT_MASTER_GUIDE.md`](PROJECT_MASTER_GUIDE.md), [`TEAM_TASK_DISTRIBUTION.md`](TEAM_TASK_DISTRIBUTION.md) and [`INDIVIDUAL_DEFENSE_PREPARATION.md`](INDIVIDUAL_DEFENSE_PREPARATION.md). This earlier guide is kept for reference.

For the presentation (5 marks) and the individual defense (5 marks per student). Every number here comes
from the committed reports; the file is named next to it so you can open it if asked.

> **Team contributions are not filled in.** Nobody has told us who did what, so this guide does not invent
> it. Each member should complete section 6 with their real contribution before the defense.

---

## 1. The project in 30 seconds

"We process the full 2015/16 season of four European leagues from StatsBomb Open Data: 1,517 matches,
5.3 million events, 4.3 GB of nested JSON. Spark ingests the JSON into Parquet (bronze), cleans and validates
it with ten counted rules (silver), and builds eleven summary tables with Spark SQL, joins and window
functions (gold). With Spark MLlib we train our own expected-goals model, evaluated on matches it has never
seen (test AUC 0.800, StatsBomb's commercial model 0.811), and cluster players into roles with KMeans. A
Streamlit dashboard reads only the gold tables and presents the story."

## 2. Suggested presentation flow (about 10 minutes)

| # | Slide / screen | Time | Key message |
|---|---|---:|---|
| 1 | Title, team, problem | 0:45 | Football is now recorded event by event; is it a big-data problem, and what can it tell us? |
| 2 | Dataset | 0:45 | StatsBomb Open Data, 4 leagues × 2015/16, 3,038 files, 4.3 GB; attribution |
| 3 | Architecture (bronze → silver → gold) | 1:00 | Why medallion layers; raw data never modified |
| 4 | Spark in action | 1:30 | Stored schemas, broadcast join, higher-order functions, Spark SQL windows; Parquet 7× faster than JSON (`reports/benchmarks.md`) |
| 5 | Data quality | 1:00 | R1–R10 counted per league; R9 = 0 after R10 fixed 33,947 Ligue 1 rows |
| 6 | Live dashboard demo | 3:00 | See section 3 |
| 7 | xG model | 1:00 | Match-grouped split, no leakage, LR vs RF vs GBT, calibration |
| 8 | Findings | 0:45 | Home advantage, xG difference beats possession, conversion vs distance |
| 9 | Limitations and future work | 0:30 | One season, local mode, 3 missing Ligue 1 matches, no tracking data |

## 3. Live demo sequence (3–4 minutes)

Before: `. .\scripts\setup_env.ps1`, then `.\.venv\Scripts\python.exe -m streamlit run dashboard\app.py`,
open http://localhost:8501 and click through every page once so the caches are warm.

1. **🏟️ Overview**: point to the KPI row (1,517 matches, 3,997 goals, 2.63 per match), the four league cards
   (champion and top scorer), and the home-advantage bar. Remove La Liga in *Leagues in view*: every KPI and
   chart updates. Put it back.
2. **🏆 Leagues & Teams** → Premier League: table with xG columns; "Finishing" chart (Leicester near the
   diagonal); "Chance balance vs points" (r printed in the title). Team comparison: Leicester City vs
   Arsenal, then the cumulative points race.
3. **⚽ Match Center**: team "Leicester City", pick any match: scoreboard, mirrored team stats, shot map, the
   xG race (stars = goals).
4. **🔎 Scouting Center**: rank by "NP goals − npxG"; open the scouting profile of the top player and compare
   with a second one; show the role scatter and the cluster-centre heatmap.
5. **🎯 xG Analytics**: three steps of the method, the model comparison bars, the calibration curve close to the
   diagonal, the coefficients (distance and angle dominate).
6. **🧪 Data Quality**: the "must be 0" grid all green per league; missing-value heatmap; explain R10.
7. **💡 Findings**: sentences generated from the data; change the league filter to show they recompute.

Fallbacks: if the laptop is slow, keep to Overview → Match Center → xG Analytics. If Spark/Java breaks, the
dashboard still runs (it only needs Python and the gold Parquet files). Screenshots of every page are in
`report/figures/dashboard_*.png`.

## 4. Code walkthrough (what to open if asked "show me")

| Question | Open |
|---|---|
| Where is the JSON read? | `src/bronze.py` → `read_per_match` (stored schema, `input_file_name`, broadcast join) |
| Where are the cleaning rules? | `src/clean.py` → `clean_events`, `build_shots`, `build_passes`, `quality_report` |
| Show a Spark SQL query | `src/analytics.py` → `league_table` (RANK window) and `home_away` |
| Show a window function | `src/analytics.py` → `team_form` (cumulative and rolling 5) |
| Show the train/test split | `src/xg_model.py` → `model_frame` (`xxhash64(match_id)`), `CrossValidator(foldCol="fold")` |
| Show KMeans | `src/player_roles.py` → `fit` (k = 3..8, silhouette) and `describe` (labels) |
| How does the dashboard get data? | `dashboard/gold_data.py` → `read_gold`, `insights` |
| Physical plan | `reports/spark_plans/shots_x_matches_join.txt` (`BroadcastHashJoin`, partition filters) |
| Tests | `tests/` (e.g. `test_xg_model.py` checks no match is in both sets) |

## 5. Likely technical questions and accurate answers

**Spark and architecture**

- *Why Spark and not pandas?* 4.3 GB of nested JSON in 3,038 files. Spark parses the files in parallel,
  keeps nested data in the JVM, and writes columnar Parquet; afterwards counting events by type takes 0.43 s
  from Parquet vs 3.16 s from JSON (`reports/benchmarks.md`). Only small gold tables reach pandas.
- *Is it really "big data" on one laptop?* It runs in local mode (one machine, 4 cores). The code has no
  driver-side loops over data, so it would run unchanged on a cluster; we say this honestly as a limitation.
- *What is lazy evaluation in your code?* In `bronze.py` reading, the regex on the file name, the join and the
  select are only a plan; nothing runs until `write.parquet`. Same for each gold table.
- *Where do you use joins, and why broadcast?* Events/shots/passes × matches (1,517 rows) and lineups ×
  canonical team names. Broadcasting the small side avoids shuffling millions of rows; the saved plan shows a
  `BroadcastHashJoin`. Benchmark: 0.44 s broadcast vs 0.60 s sort-merge.
- *Why partition by competition and season?* Reading one league prunes partitions (`PartitionFilters` in
  the plan) and re-running one league overwrites only its partitions (dynamic overwrite).
- *What does `cache()` do here?* Keeps a DataFrame that is reused (events in analytics, shots in xG, the
  KMeans input for six values of k) in memory; benchmark 0.90 s → 0.43 s.
- *Why stored schemas instead of inference?* Inference would read every file twice and can give different
  types per file; stored schemas give one stable type and a schema-drift check reports new fields (none).

**Data quality**

- *How did you handle missing values?* We measure them per column and league
  (`reports/missing_values_PL_LL_SA_L1.json`) and decide per column: under_pressure null = false (StatsBomb
  convention); pass outcome null = Complete; freeze-frame features null for penalties, imputed with the
  training median inside the xG pipeline; missing locations stay null (non-spatial events like
  substitutions); referee/stadium gaps (La Liga 19, Ligue 1 30/5 matches) do not affect any analysis.
- *Duplicates?* Duplicate event ids, duplicate match ids and duplicate team lineups are checked per league:
  all 0.
- *What was R10?* When Ligue 1 was added, the score check (R9) found 14 matches where event goals did not
  match the score. Cause: Marseille and Caen appear under two spellings for the same team id. R10 takes one
  name per team id from the matches file (33,947 Ligue 1 event rows renamed). After that R9 = 0 in all leagues.
- *Did you find a bug in your own pipeline?* Yes. Spark's `greatest/least` ignore nulls, so the clipping rule
  turned 37,460 missing locations (substitutions, half start, etc.) into (0, 0), and the report said 0
  events lacked a location. We fixed `_clip` to keep nulls and added a test. It did not change any gold table
  or the model, because shots and passes always have locations.
- *Why are three Ligue 1 matches missing?* StatsBomb publishes 377 of 380; six teams have 37 matches, so PSG
  shows 93 points instead of the official 96.

**Machine learning**

- *What is xG?* The probability that a shot becomes a goal given what is known when it is taken (position,
  angle, body part, defenders, goalkeeper). Summing it measures chance quality.
- *Why not use StatsBomb's xG as a feature?* It is the provider's own prediction of the same target; using it
  would be leakage and we would just copy their model. We use it only as a benchmark.
- *Why split by match?* Shots from the same match share context (teams, score, weather). A random shot
  split puts the same match on both sides and inflates the score. Our report shows `matches_in_both = 0`,
  and CV folds are match-based too.
- *Why are penalties excluded?* Different situation with a near-constant conversion rate (~75%) and no freeze
  frame; they would distort an open-play model.
- *Why logistic regression as the final model?* Lowest test log loss (0.2564 vs GBT 0.2571, RF 0.2658); GBT
  has the same AUC (0.801 vs 0.800). LR is simpler, faster (39 s vs 126 s) and its coefficients are
  interpretable.
- *Why log loss and not accuracy?* Only 9.6% of shots are goals, so "always no goal" is 90% accurate.
  xG is used as a probability, so we need probability metrics: log loss, Brier, calibration.
- *How good is the model?* Test AUC 0.800 vs 0.500 baseline and 0.811 for StatsBomb's commercial model;
  log loss 0.256 vs 0.317 baseline and 0.250 StatsBomb. Calibration bins with many shots are close
  (0.042 predicted vs 0.040 observed; 0.140 vs 0.155).
- *What matters most?* Standardised coefficients: distance −0.94, angle +0.52, header −0.34, opponents in
  cone −0.31, goalkeeper distance +0.25.
- *Why did the Premier-League-only model do worse?* Fewer shots (9.8k vs 37.5k): AUC 0.782, log loss 0.281.
- *KMeans: how was k chosen?* Silhouette for k = 3..8; k = 3 is best (0.407). Labels come from the most
  above-average centroid features (defensive, ball-winning, attacking). 0.4 means the roles overlap.
- *Why 900 minutes?* Per-90 rates of players with few minutes are noisy.

**Dashboard**

- *Is anything live or hard-coded?* No. Every number is read from gold Parquet or report JSON; findings are
  computed when the page renders; the data is the historical 2015/16 season (stated in the sidebar).
- *Why does it start fast?* It never runs Spark; gold tables are ≈5 MB and cached with `st.cache_data`.

## 6. Team contributions (to be completed by the team)

| Member | Role | What they built or analysed (files) | Defense topics they will answer |
|---|---|---|---|
| _Name 1_ | _…_ | _…_ | _…_ |
| _Name 2_ | _…_ | _…_ | _…_ |
| _Name 3_ | _…_ | _…_ | _…_ |
| _Name 4_ | _…_ | _…_ | _…_ |
| _Name 5_ | _…_ | _…_ | _…_ |
| _Name 6_ | _…_ | _…_ | _…_ |

Implementation was AI-assisted (Claude); state this if asked, and make sure each member can explain the
parts they present.
