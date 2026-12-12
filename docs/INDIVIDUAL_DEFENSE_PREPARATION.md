# Individual defense preparation

Each student is marked individually out of 5:

| Criterion | Marks | What the examiner looks for | How to earn it |
|---|---:|---|---|
| Role and contribution clarity | 1.5 | You can say clearly what you owned and what you did | Use your personal explanation (below), and name your files and functions |
| Technical understanding of the Spark pipeline and code | 2 | You understand *how* it works, not just *what* it does | Explain with the real code: function names, the Spark operation, why it was chosen |
| Q&A responsiveness | 1.5 | Direct, correct answers, including outside your area | Answer first, then justify with one number or file; say "I don't know, but here is where it is" rather than guess |

Areas follow `docs/TEAM_TASK_DISTRIBUTION.md`. Every member must also know the **five core explanations** in §1
and the **shared question bank** in §7. The numbers are from the four-league run and can be checked in
`docs/PROJECT_MASTER_GUIDE.md`.

**Answering technique.** (1) Answer in one sentence. (2) Give the evidence: a number, a file or a function.
(3) Stop. If you don't know: "That part is Member N's; what I know is … and it is implemented in …".
Never invent a number.

---

## 1. Five things every member must be able to explain

**Why Spark?** "The input is 3,038 nested JSON files, 4.3 GB and 5.3 million events, with arrays inside
events. Spark reads the files in parallel with a fixed schema, keeps the data out of the Python process,
optimises the joins and aggregations, and lets us process the nested freeze-frame arrays in place. Pandas
would have to load everything into memory first. We use pandas only for the final gold tables, which are a few MB."

**How data moves through the pipeline.** "Raw JSON is downloaded unchanged. `bronze.py` converts it to
Parquet with league keys. `clean.py` applies rules R1–R10 and writes flat silver tables (events, shots, passes,
matches, player minutes) and the quality report. `analytics.py` aggregates them into 11 gold tables with Spark SQL,
joins and window functions. `xg_model.py` and `player_roles.py` train MLlib models on silver shots and gold
player stats. The dashboard reads only the gold tables and reports."

**How the ML results are produced.** "xG: 37,488 non-penalty shots, label = goal. We split by match (302 test
matches, none in training), build a Spark ML Pipeline (indexing, one-hot, median imputation, assembling,
scaling), tune three models with 3-fold cross-validation by match, and evaluate on the test set. Logistic regression
wins on log loss: AUC 0.800, log loss 0.256, against 0.811 and 0.250 for StatsBomb. KMeans: 1,251 players with 900+
minutes, 11 standardised per-90 features, k = 3 to 8, best silhouette at k = 3 (0.407)."

**How the dashboard gets its data.** "`gold_data.read_gold` reads the gold Parquet folders with pandas, and
the reports are JSON. Everything is cached with `st.cache_data`. The dashboard never starts Spark and makes no
web requests, and the findings are computed from the tables when the page renders."

**How the components connect.** "Download → bronze → silver → gold → dashboard. Each stage is a script that
reads the previous layer from disk, so any stage can be re-run on its own. Data quality reports come from the
silver stage, model reports from the MLlib stage, and both are shown on the dashboard."

---

## 2. Member 1: dataset, collection and preprocessing

**Personal explanation (about 1 minute).** "I was responsible for the data: where it comes from, how we
download it and how we make it clean. The data is StatsBomb Open Data for the 2015/16 season of four leagues:
1,517 matches and 5.3 million events in 3,038 JSON files. `download_statsbomb.py` downloads them in parallel,
validates each file and writes it atomically. In `clean.py` I define ten rules, R1 to R10. Each one is a decision
about a data problem, and each is counted per league in the quality report. The most important are R9, a
validation that recounts every goal from the events against the final score (0 mismatches), and R10, which
fixed 33,947 Ligue 1 rows where one team had two spellings. My personal contribution was: *(fill in)*."

**Questions about your own work**
1. *What is in one events file?* All events of one match in order (about 3,500), each with type, team,
   player, location [x, y] on a 120 × 80 pitch, time, and nested details (`pass.*`, `shot.*`, including the
   freeze frame).
2. *Why keep the raw files unchanged?* Reproducibility: every later layer can be rebuilt from them, and
   a cleaning mistake can be fixed without downloading again.
3. *Walk me through R2.* A location outside 0–120 × 0–80 is clipped to the boundary and flagged
   (`flag_location_clipped`). 15 events in total. A missing location stays null; `_clip` guards against
   Spark's `greatest`/`least` ignoring nulls.
4. *Why is a null pass outcome "Complete"?* StatsBomb records an outcome only for failed passes, so null
   means completed (R4). "Unknown" outcomes (9,620) are kept but excluded from completion % (R5).
5. *How did you find the Ligue 1 name problem?* By comparing each event's team name with the canonical
   name for its team id from the matches file (`team_name_mismatches_by_league`). Marseille and Caen had two
   spellings. We rewrite the name by id with a broadcast join, and the mismatch count afterwards is 0.
6. *How are minutes played calculated?* From the lineup position spells (`from`/`to` clock). A spell
   without an end lasts until the match's last event. The spells are summed per player per match
   (`build_player_minutes`).
7. *What does "shots without freeze frame" (R8) mean for the model?* 354 shots have no freeze frame; their
   defender counts are null. Penalties are excluded from the model, and the remaining nulls are imputed with the
   median inside the ML pipeline.
8. *How do you count missing values?* `missing_values` does one Spark aggregation per silver table, with a null count
   per key column per league, written to `reports/missing_values_PL_LL_SA_L1.json` and shown as a heatmap.

**Difficult follow-ups**
* *"Is clipping a location not changing the data?"* Yes, deliberately and visibly: only 15 of 5.3 M
  events, all flagged, and only to keep coordinates on the pitch for geometry. The original stays in bronze.
* *"How do you know there are no duplicates you missed?"* We check event ids, match ids and (player, match)
  lineup rows. All are 0. The R1 dedupe code exists and is tested, but it never had to run.
* *"Why not drop rows with nulls?"* Most nulls carry meaning (a pass without a recipient failed, and a
  substitution has no location). Dropping them would bias completion rates and minutes.

## 3. Member 2: Spark architecture and processing pipeline

**Personal explanation.** "I own the Spark side of the pipeline. `utils.get_spark` creates a local
SparkSession with 8 shuffle partitions, dynamic partition overwrite, UTC time and Arrow. `bronze.py` reads all
JSON with stored schemas, gets the match id from the file name with `input_file_name`, and broadcast-joins the
small match-key table, so the 5.3 M events are never shuffled. It writes Parquet partitioned by competition and season.
`analytics.py` builds 11 gold tables: the league table in Spark SQL with `RANK()` over a window, form with rolling
windows, team and player stats with multi-table joins, and it saves the physical plan as evidence. I also
measured the choices: Parquet is 7× faster than JSON, and broadcast beats sort-merge. My personal contribution was:
*(fill in)*."

**Questions about your own work**
1. *What are the driver and the executors here?* The driver is the Python script's JVM side that plans and
   schedules. In `local[*]` the executors are threads in the same JVM, one per core, each running a task on one
   partition.
2. *Show me a transformation and an action.* `filter`, `join`, `withColumn` are transformations;
   `count()` in `bronze.run` and `write.parquet` are actions.
3. *What does the saved plan show?* `BroadcastHashJoin` (the match table is broadcast) and
   `PartitionFilters: competition_id IN (2,11,12,7)` (only those folders are read), inside an
   `AdaptiveSparkPlan`.
4. *Why stored schemas?* Inference would read every file once more and could guess different types per
   file. A fixed schema gives one pass and stable types; `schema_drift` checks samples for new fields.
5. *Explain `league_table`.* Each match becomes two team rows (union of home and away views), then a SQL
   `GROUP BY` sums points and goals, and `RANK() OVER (PARTITION BY competition_id ORDER BY points, GD, GF)`
   gives the position. Leicester comes out 1st with 81.
6. *Where do you use window functions besides rank?* `team_form`: cumulative points, last-5 form
   (`rowsBetween(-4, 0)`) and position after each match. Possession share is a count divided by its sum over the match.
7. *Why `cache()`?* The events and team stats DataFrames feed 5 gold tables; caching avoids recomputing them.
   Benchmark: 0.90 s → 0.43 s.
8. *Why partition by competition?* So re-running one league overwrites only its folders (dynamic overwrite),
   and readers skip other leagues (partition pruning).

**Difficult follow-ups**
* *"Local mode is not big data. Why Spark at all?"* The same code scales to a cluster unchanged. Even
  locally, Spark uses all cores, plans lazily, prunes columns and partitions, and avoids loading 4.3 GB into one
  process. We measured the effect in `reports/benchmarks.md`.
* *"What would change on a cluster?"* The master URL and the memory settings, plus storage on HDFS or S3 instead
  of the local disk. The broadcast joins and partitioned Parquet are already cluster-friendly.
* *"Why 8 shuffle partitions?"* The default of 200 creates many tiny tasks for a few million rows on 4 cores.
  8 keeps tasks busy without overhead. It is configurable (`FSA_SHUFFLE_PARTITIONS`).

## 4. Member 3: EDA and football analytics

**Personal explanation.** "I analysed what the data shows. The EDA notebook does every aggregation in Spark
and converts only small results for plotting. Main patterns: points follow xG difference (r = 0.89) much more
than possession (0.64); home teams win 41–48% of matches in every league; the most goals come in the last 15
minutes; conversion falls from 45% within 6 yards to 2.3% beyond 25. On the dashboard, the Findings page
recomputes these statements from the gold tables for whatever leagues are selected. My personal contribution
was: *(fill in)*."

**Questions about your own work**
1. *What is xG and whose xG is in the team tables?* The probability that a shot is scored. Team and player xG
   in the gold tables is StatsBomb's xG from the data (the reference model); our own model is on the xG
   Analytics page.
2. *What is npxG?* xG without penalties, a fairer measure of open-play chance creation.
3. *How is possession calculated?* The share of a match's on-ball events during the team's possession
   (`team_match_stats`), not ball-in-play time. It is a proxy.
4. *What is a progressive pass?* A pass that moves the ball at least 25% closer to the opponent's goal centre
   (`build_passes`).
5. *Why per 90?* Players play different minutes; dividing by minutes/90 makes rates comparable. We require 900+
   minutes for roles to limit noise.
6. *How did you compute goal timing with stoppage time?* 15-minute buckets; first-half stoppage time goes into
   30–45+ and second-half stoppage into 75–90+ (`goal_timing`). Own goals are included.
7. *Is the late-goals finding fair, given that the last bucket includes stoppage time?* Partly not: 75–90+ is
   longer than 15 minutes. That is why we say "the most goals in the final block", not "per minute".
8. *Which league is most attacking?* La Liga has the most goals per match (2.74) and the highest conversion (11.1%);
   Serie A has the most shots (26.3) but the lowest conversion (9.5%).

**Difficult follow-ups**
* *"Correlation is not causation."* Agreed. We present it as association over one season. It is consistent in
  all four leagues (0.84–0.91), and xG is a known leading indicator in football analytics.
* *"Leicester won with poor possession. Doesn't that contradict you?"* No, it supports the point:
  possession doesn't decide titles, chances do. Leicester were efficient (goals above xG) and defended well.
* *"Is any finding hard-coded?"* No. `gold_data.insights` builds the sentences from the tables at run time;
  change the league filter and they change (tested in `tests/test_dashboard.py`).

## 5. Member 4: machine learning and model evaluation

**Personal explanation.** "I built the two MLlib models. The xG model predicts whether a non-penalty shot is
scored, from features known at the moment of the shot: distance, angle, defenders in the shooting cone,
goalkeeper distance, body part, technique, shot type, play pattern and flags. StatsBomb's own xG is excluded as
a feature because it would be leakage; it is our benchmark. We split by match, so no match is in both training and
test, and tune three algorithms with 3-fold cross-validation by match. Logistic regression is best on log loss:
AUC 0.800 and log loss 0.256 on 302 unseen matches, close to StatsBomb's 0.811 and 0.250. For player roles,
KMeans on 11 standardised per-90 features picks k = 3 by silhouette. My personal contribution was:
*(fill in)*."

**Questions about your own work**
1. *What is the target and how imbalanced is it?* `is_goal`, with a goal rate of 9.6%. That is why we use AUC,
   PR-AUC and log loss rather than accuracy (always predicting "no goal" would be 90% accurate).
2. *What is in the Pipeline and why is it a Pipeline?* StringIndexer → OneHotEncoder → Imputer (median) →
   VectorAssembler → StandardScaler (LR only) → classifier. Inside a Pipeline every step is fitted on training folds
   only, so no test information leaks into the encoding or the imputation.
3. *How exactly is the split made?* `abs(xxhash64(match_id)) % 5 == 0` → test. It is deterministic, about 20% of
   matches, and folds use the next digits of the same hash. An `assert` guarantees `matches_in_both == 0`.
4. *Explain log loss.* The average of −[y log p + (1−y) log(1−p)]. A confident wrong prediction costs a lot. A constant
   prediction at the base rate gets 0.317; we get 0.256.
5. *What does the calibration chart show?* Shots grouped by predicted probability against their real goal rate.
   Points near the diagonal mean "a 0.25 xG shot really goes in about 25% of the time". Ours does: 0.244 predicted,
   26.6% observed.
6. *Which features matter most?* The standardised LR coefficients: distance −0.94, angle +0.52, header −0.34,
   opponents in cone −0.31, goalkeeper distance +0.25.
7. *Why StandardScaler in KMeans?* KMeans uses Euclidean distance. Without scaling, high-count features (carries)
   would dominate low-count ones (shots).
8. *What does silhouette 0.407 mean?* Points are on average clearly closer to their own cluster than to the next
   one, but the clusters overlap. Football roles are a spectrum, not hard boxes.

**Difficult follow-ups**
* *"You chose the best model on the test set. Isn't that leakage?"* Mild selection bias, yes. LR and GBT
  differ by 0.0007 log loss, so the choice hardly matters, and the hyper-parameters were chosen only by cross-validation on
  training data. A cleaner design would select on a validation split; we document this as a limitation.
* *"GBT has the higher AUC. Why not GBT?"* The AUCs differ by 0.001, which is within noise. LR has better log loss,
  trains 3× faster and is interpretable, and for a probability model log loss is the right criterion.
* *"Your model is worse than StatsBomb's."* Yes, by 0.011 AUC. StatsBomb is a commercial model with more
  features and data; ours uses one season and transparent features. Being that close is the result.
* *"k = 3 is the smallest you tried. Maybe k = 2 is better?"* Possible. k = 2 would only split attackers from
  the rest, which is not useful as roles. We report the silhouette for every k so the trade-off is visible.

## 6. Member 5: dashboard, integration, testing and presentation

**Personal explanation.** "I own the dashboard and the integration. The Streamlit app has seven pages
(Overview, Leagues & Teams, Scouting Center, Match Center, xG Analytics, Data Quality and Findings), each with KPIs,
Plotly charts and filters; the sidebar league filter applies to every page. It reads only what Spark wrote:
gold Parquet through pandas and report JSON, cached with `st.cache_data`. It starts no Spark and makes no web
requests, so it opens instantly and works offline. There are 118 automated tests, including Streamlit AppTest
renders of every page for every league. My personal contribution was: *(fill in)*."

**Questions about your own work**
1. *Why Streamlit?* Python end to end (same language as the pipeline), fast to build interactive pages,
   with built-in caching and widgets.
2. *Why not run Spark inside the dashboard?* Starting a JVM per session takes seconds, and the heavy work
   only needs to happen once. Separating processing from presentation is the standard design.
3. *How does the league filter work?* A sidebar multiselect; every page filters the loaded gold tables by the
   `league` column (`gold_data.filter_leagues`) before computing KPIs and charts.
4. *What does AppTest check?* It runs the app script headless, selects each page and each league, and fails on any
   exception (`tests/test_dashboard_app.py`, `tests/test_dashboard.py`).
5. *Where do the crests come from?* Local image files in `dashboard/assets/crests/`, named by club. When a file is
   missing, the club shows an initials badge in its colours (`clubs.crest_uri`). We never use a random image.
6. *How is Match Center's xG race built?* Each team's shots in the match, sorted by time, with cumulative xG
   (from `shots_map`); goals are marked with ★.
7. *What happens with no data?* A setup message names the script to run; empty filters show an info message.
8. *What would you improve?* Deployment (Streamlit Community Cloud with a small data sample), and a download
   button for tables.

**Difficult follow-ups**
* *"How do I know a dashboard number is right?"* Every KPI traces to a gold table or report. For example, the
  matches KPI is the sum of `league_comparison.matches` = 1,517, the same as the quality report. Show it in the file.
* *"Is the dashboard live data?"* No. It is the 2015/16 season, processed by our pipeline, and we never present
  it as live.
* *"What if the demo PC fails?"* Screenshots of every page are in `report/figures/` and the slides (backup plan,
  `docs/FINAL_DEMO_GUIDE.md` §7).

---

## 7. Shared question bank (all members)

### Project and dataset
1. **What problem do you solve?** We measure what goes with winning, how good each chance was (xG) and which player
   roles exist, from a full season of event data in four leagues.
2. **Why this dataset?** It is free, professional-grade, large (5.3 M events), nested and multi-table, so it
   needs Spark, and it covers complete seasons.
3. **How big is it?** 3,038 files, 4.3 GB raw; 1,517 matches; 5,321,459 events; 37,888 shots.
4. **What's missing?** 3 Ligue 1 matches (StatsBomb publishes 377 of 380); data is one season only; there is
   no tracking data.
5. **Licence?** StatsBomb Open Data terms: free for non-commercial research, with attribution. The attribution
   is in the README, the report and the dashboard footer.

### Spark and PySpark
6. **DataFrame vs RDD?** DataFrames have a schema and go through the Catalyst optimiser and Tungsten execution;
   RDDs don't. We use DataFrames everywhere.
7. **What is Catalyst?** Spark's query optimiser: it turns DataFrame and SQL code into an optimised physical
   plan (predicate pushdown, column pruning, join strategy).
8. **Narrow vs wide transformation?** Narrow ones (filter, select) work within a partition. Wide ones (groupBy,
   join) need a shuffle across partitions. Broadcast joins avoid the shuffle for small tables.
9. **What is a shuffle and why avoid it?** Data is redistributed between partitions by key, which means disk
   and network I/O. It is the most expensive step.
10. **Where do you use Spark SQL?** `league_table`, `home_away` and `league_comparison` on temporary views.
11. **What are higher-order functions?** SQL functions that take a lambda (`filter`, `transform`), used on the
    freeze-frame arrays in `build_shots`.
12. **Why Parquet?** It is columnar (read only the needed columns), compressed, typed and splittable. It is 7×
    faster than JSON in our benchmark.
13. **What is AQE?** Adaptive Query Execution: Spark re-optimises a plan at run time with real statistics
    (on by default; "AdaptiveSparkPlan" in our plan).
14. **What does `input_file_name()` do?** It returns the source file of each row; we extract the match id
    from it.
15. **What is MLlib?** Spark's machine-learning library (Pipelines, feature transformers, models, tuning,
    evaluators). We use LogisticRegression, RandomForest, GBT, KMeans, CrossValidator and the evaluators.

### Preprocessing
16. **Name three cleaning rules.** R2 clip off-pitch locations; R9 goals vs score must match; R10 one name per
    team id.
17. **How did you validate the cleaning?** R9 = 0 mismatches in 1,517 matches, 0 duplicates, and a re-run
    in a second environment reproduced every count exactly.
18. **What bug did you find?** Missing locations became (0, 0) because `greatest`/`least` skip nulls; fixed
    in `_clip` with a test.

### EDA
19. **Most important finding?** Points vs xG difference r = 0.889 against 0.639 for possession.
20. **Home advantage numbers?** Home wins 41.3% (PL) to 48.2% (LL); home sides average more goals and xG in every
    league.
21. **Why do late goals happen?** Fatigue and game state: trailing teams take risks. The last block also includes
    stoppage time.

### ML and evaluation
22. **Define ROC-AUC.** The probability that a random goal is ranked above a random non-goal; 0.5 is random.
23. **Define PR-AUC and why it is useful here.** The area under precision-recall. It focuses on the rare positives,
    and its baseline is the goal rate (0.096); ours is 0.383.
24. **Define the Brier score.** The mean squared error of the probabilities: 0.0726 (base rate 0.0870).
25. **Why not accuracy?** With 9.6% goals, predicting "never a goal" is 90.4% accurate and useless.
26. **What is leakage and how did you prevent it?** Information unavailable at prediction time entering
    training. We exclude StatsBomb xG and post-shot fields, split by match, fit the preprocessing inside the
    Pipeline, and use match-based CV folds.
27. **How many shots in train and test?** 29,980 shots from 1,215 matches; 7,508 from 302 matches.
28. **What are the KMeans clusters?** Defenders (479), ball-winners and wide players (481) and attackers (291),
    labelled by the centre values.

### Dashboard and integration
29. **How many pages, and which?** Seven: Overview, Leagues & Teams, Scouting Center, Match Center, xG
    Analytics, Data Quality and Findings.
30. **Where are the model results shown?** The xG Analytics page (metrics, calibration, features, our xG vs
    StatsBomb) and the Scouting Center (roles).
31. **How do you reproduce everything?** `.\scripts\run_windows.ps1 -Leagues PL,LL,SA,L1`, then
    `streamlit run dashboard\app.py`; `pytest -q` for the tests.

### Hard questions
32. **"What did *you* personally do?"** Answer with your *To fill in* line: specific files, functions or
    decisions. Don't describe the whole team's work as yours.
33. **"Which part was AI-assisted?"** Be honest and consistent as a team (agree on the answer before the
    defense). Explain that you understand and can modify every part, and show it.
34. **"If the data were 100× bigger, what breaks first?"** The driver memory for collect-based steps (the
    match-id list in bronze is small, so it is fine). Then the local disk and run time. The fixes are a cluster, a larger
    shuffle partition count and cloud storage. The code structure stays the same.
35. **"What would you do with more time?"** More seasons, tracking data, possession-value models (xT), a
    validation split for model selection, and deploying the dashboard.
36. **"Show me where X happens in the code."** Use the repository map in `docs/PROJECT_MASTER_GUIDE.md` §I
    (requirement → file → function → line).

## 8. Practice plan

1. Each member reads their section and the master guide sections for their area (1–2 hours).
2. Pair practice: Member 1 ↔ 2, Member 3 ↔ 4, and Member 5 quizzes everyone with §7 (30 minutes each).
3. Run the demo once end to end on the demo PC (`docs/FINAL_DEMO_GUIDE.md` §4–5).
4. Each member opens their main file and explains one function aloud without notes.
