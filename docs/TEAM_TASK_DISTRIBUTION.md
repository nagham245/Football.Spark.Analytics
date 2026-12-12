# Team task distribution (five members)

The project is divided into five areas of about equal technical weight, based on the code that is actually in
the repository. Every major component has one owner and one back-up, so no part depends on a single person.

**Names and contributions.** Use the placeholders *Member 1 … Member 5* until the team fills them in. This
document says who will **explain and defend** each area. It does not claim who wrote which line. The git history
(`git shortlog -sne --all`) shows commits from the original baseline authors, two team accounts and the AI
assistant. Each member should write their real personal contribution in the line marked *To fill in*. Do not
copy the area description as a contribution unless it is true.

| Member | Area | Main files | Back-up for |
|---|---|---|---|
| Member 1 | Dataset, collection and preprocessing | `scripts/download_statsbomb.py`, `src/clean.py`, `src/schemas/`, `reports/data_quality_*`, `reports/missing_values_*` | Member 2 |
| Member 2 | Spark architecture and processing pipeline | `src/utils.py`, `src/config.py`, `src/bronze.py`, `src/analytics.py`, `scripts/run_windows.ps1`, `scripts/setup_env.ps1`, `scripts/benchmarks.py`, `reports/spark_plans/`, `reports/benchmarks.md` | Member 1 |
| Member 3 | EDA and football analytics | `notebooks/02_eda.ipynb`, `scripts/build_eda_notebook.py`, gold tables `league_comparison`, `home_away`, `goal_timing`, `shot_zones`, `team_season`; `dashboard/gold_data.py::insights`; Findings page | Member 4 |
| Member 4 | Machine learning and model evaluation | `src/xg_model.py`, `src/player_roles.py`, `reports/model/`; xG Analytics page; player roles on the Scouting Center | Member 3 |
| Member 5 | Dashboard, integration, testing and presentation | `dashboard/app.py`, `theme.py`, `clubs.py`, `pitch.py`, `scripts/fetch_crests.py`, `tests/`, `presentation/`, `docs/FINAL_DEMO_GUIDE.md` | everyone (integration) |

Spark appears in every area (Member 1's cleaning and Member 4's MLlib are Spark code too), so each member can
answer a Spark question about their own part.

---

## Member 1: dataset, collection and preprocessing

1. **Main responsibility.** Where the data comes from, how it is downloaded, and how raw events become
   clean, validated silver tables.
2. **Files and folders.** `scripts/download_statsbomb.py`; `src/clean.py`; `src/schemas/*.json`;
   `data/README.md`; `reports/data_quality_PL_LL_SA_L1.{md,json}`; `reports/missing_values_PL_LL_SA_L1.json`;
   `tests/test_clean.py`.
3. **Functions to understand.** `download_statsbomb.fetch`, `save`, `main`. In `clean.py`: `_clip`, `clean_events`,
   `dedupe_events`, `canonical_team_names`, `standardise_team_names`, `build_shots` (with
   `_in_cone_expr`), `build_passes`, `build_matches`, `build_player_minutes`, `score_mismatches`, `_by_league`,
   `quality_report`, `missing_values`, `run`.
4. **Technical contribution (evidence in the repo).** Rules R1–R10 with per-league counts; missing-value
   table; duplicate checks; the R10 fix for 33,947 Ligue 1 rows; the `_clip` null bug fix with a test.
   *To fill in: what you personally did.*
5. **What to explain in the presentation.** The dataset slide (source, 4 leagues, 1,517 matches, 5.3 M
   events, nested JSON); the preprocessing slide (R1–R10, R9 = 0, R10); the limitation of 3 missing Ligue 1 matches.
6. **Demo responsibility.** The Data Quality page: the validation grid, the cleaning rules per 100k events and the
   missing-values heatmap. Optionally open `reports/data_quality_PL_LL_SA_L1.md`.
7. **Expected questions.**
   * How did you handle missing values?
   * How do you know the cleaned data is correct?
   * What does a freeze frame contain and how did you use it?
8. **Strong answers.**
   * "Each null was handled by meaning, not with one rule: a null pass outcome means *complete* in
     StatsBomb's convention (R4), and null pressure flags mean *false* (R6). Missing locations stay null instead of
     becoming (0, 0); we found and fixed that bug. We report the nulls per column and league in
     `missing_values_*.json`."
   * "R9 recounts every goal from the event stream (shots plus own goals) and compares it with the
     official score: 0 mismatches in all 1,517 matches. We also check for 0 duplicate event, match and lineup ids."
   * "A freeze frame is the position of every visible player at the moment of the shot. We use Spark
     higher-order functions (`filter`, `transform`) on that array to count opponents in the shooting
     triangle and near the shooter, without exploding the array."
9. **Practical tasks to be able to do.** Run `python src/clean.py --leagues PL`; open the quality report
   and explain any row; find R10 in the code; run `pytest tests/test_clean.py`.
10. **Connections.** Reads Member 2's bronze tables; the silver shots are the input of Member 4's xG model;
    silver events, passes and minutes feed Member 2's gold tables; the quality report feeds Member 5's Data
    Quality page.

## Member 2: Spark architecture and processing pipeline

1. **Main responsibility.** How Spark is set up and used end to end: SparkSession, bronze ingestion, the
   gold analytics layer (Spark SQL, joins, windows), and performance.
2. **Files and folders.** `src/utils.py`, `src/config.py`, `src/bronze.py`, `src/analytics.py`,
   `scripts/run_windows.ps1`, `scripts/setup_env.ps1`, `scripts/benchmarks.py`, `reports/benchmarks.md`,
   `reports/spark_plans/shots_x_matches_join.txt`, `tests/test_bronze.py`, `tests/test_sql.py`,
   `tests/test_analytics.py`.
3. **Functions to understand.** `utils.get_spark`, `utils.load_schema`; `bronze.read_matches`,
   `read_per_match`, `match_id_from_path`, `schema_drift`, `write`, `run`; `analytics.team_match_rows`,
   `league_table` (SQL + `RANK()`), `team_match_stats`, `team_form` (windows), `home_away`,
   `league_comparison` (SQL with CTEs), `player_season`, `shots_map` (broadcast), `write_gold`, `run`
   (cache, plan export).
4. **Technical contribution (evidence).** The medallion layout; stored schemas; broadcast joins; 11 gold
   tables; the saved physical plan; benchmarks (Parquet 7× faster than JSON, broadcast vs sort-merge, cache).
   *To fill in.*
5. **What to explain.** The Spark architecture slide (driver, executors, local mode), the "how PySpark is
   used" slide and the pipeline slide; why Spark and not pandas.
6. **Demo responsibility.** If asked, run `python src/analytics.py --leagues PL LL SA L1` live (about 30 s) and
   show `BroadcastHashJoin` and `PartitionFilters` in the saved plan.
7. **Expected questions.**
   * What is lazy evaluation and where do you see it?
   * Why a broadcast join?
   * Is this really distributed?
8. **Strong answers.**
   * "Transformations only build a plan; an action runs it. In `bronze.run` the JSON is parsed once, at
     `write.parquet`. Catalyst can then push the partition filter into the file scan, as the saved plan shows."
   * "The match-key table has 1,517 rows and the events table 5.3 M. Broadcasting the small one copies it to
     every task, so the big table is never shuffled. Measured: 0.44 s vs 0.60 s for sort-merge."
   * "It runs in local mode, `local[*]`: one machine, with one task per core. The code is cluster-ready
     (partitioned Parquet, no driver-side collects of big data); only the master URL would change. We don't
     claim cluster runs."
9. **Practical tasks.** Explain every setting in `get_spark`; run one stage; read the plan file; change the shuffle
   partitions through `FSA_SHUFFLE_PARTITIONS`; run `pytest tests/test_sql.py`.
10. **Connections.** Produces bronze for Member 1 and gold for Members 3 and 5; Member 4's models use the same
    SparkSession settings.

## Member 3: EDA and football analytics

1. **Main responsibility.** What the data says: the exploratory analysis, the football metrics and the
   findings.
2. **Files and folders.** `notebooks/02_eda.ipynb`, `scripts/build_eda_notebook.py`, gold tables
   `league_comparison`, `home_away`, `goal_timing`, `shot_zones`, `team_season`, `player_season`;
   `dashboard/gold_data.py` (`insights`, `key_findings`); `page_findings` and `page_overview` in `dashboard/app.py`.
3. **Functions to understand.** `analytics.goal_timing` (15-minute buckets, own goals included), `shot_zones`
   (distance bands), `home_away`, `league_comparison`; notebook sections 1–10; `gold_data.insights`.
4. **Technical contribution (evidence).** The notebook (10 sections, every aggregation in Spark); the computed
   findings: points vs xG difference r = 0.889, possession r = 0.639, home win 41–48%, late goals, conversion by
   distance. *To fill in.*
5. **What to explain.** The EDA slide and the findings slide; the meaning of each metric (xG, npxG, conversion,
   progressive pass, per 90).
6. **Demo responsibility.** The Overview page (KPIs, league cards, home advantage, goal timing) and the
   Findings page (change the league filter and show the findings recompute).
7. **Expected questions.**
   * What is the most important finding and how sure are you?
   * Why is possession a weaker predictor than xG difference?
   * How are the findings computed? Are they hard-coded?
8. **Strong answers.**
   * "Across 80 teams, points correlate 0.89 with xG difference. It's a correlation over one season, not
     proof of cause, but it holds in each league separately (0.84 to 0.91)."
   * "Possession can be sterile: a team can keep the ball without creating chances, and some sides
     (Leicester 2015/16) win with low possession and good chances. xG difference measures chances created minus
     chances conceded, which is closer to what decides matches."
   * "`gold_data.insights` computes them from the loaded gold tables each time the page renders, for the
     leagues in the filter. Nothing is typed in by hand."
9. **Practical tasks.** Re-run the notebook; explain any chart in it; find where `goal_timing` assigns
   stoppage time; change the sidebar filter and explain the changes.
10. **Connections.** Uses Member 2's gold tables and Member 1's silver shots; explains the StatsBomb xG that
    Member 4 benchmarks against; the findings appear on Member 5's dashboard and slides.

## Member 4: machine learning and model evaluation

1. **Main responsibility.** The expected-goals model and the player-role clustering: design, training,
   evaluation and interpretation.
2. **Files and folders.** `src/xg_model.py`, `src/player_roles.py`, `reports/model/xg_metrics_*.{md,json}`,
   `reports/model/player_roles_*.{md,json}`, gold `xg_calibration_*`, `xg_test_predictions_*`,
   `player_roles_*`, `data/processed/models/`; `page_xg` and the roles section of `page_players`;
   `tests/test_xg_model.py`, `tests/test_player_roles.py`.
3. **Functions to understand.** `xg_model.model_frame` (split and folds), `feature_stages`, `candidates`,
   `prob_metrics`, `calibration`, `run`; `player_roles.prepare`, `fit`, `describe`, `run`.
4. **Technical contribution (evidence).** Match-based split with `matches_in_both = 0`; CV with `foldCol`;
   3 models + 2 benchmarks; LR AUC 0.800 / log loss 0.2564 vs StatsBomb 0.811 / 0.2503; KMeans k = 3,
   silhouette 0.407. *To fill in.*
5. **What to explain.** The xG methodology slide, the evaluation slide, KMeans and the clusters slide.
6. **Demo responsibility.** The xG Analytics page (KPIs, leaked matches = 0, calibration, features) and the
   Player roles section of the Scouting Center.
7. **Expected questions.**
   * Why did you split by match instead of randomly?
   * Why choose logistic regression when GBT has a slightly higher AUC?
   * How did you choose k?
8. **Strong answers.**
   * "Shots in one match share players, scoreline and conditions. A random split puts shots from the same match
     in training and testing, so the test score looks better than it is. We hash the match id: 302 test matches,
     0 shared with training, and the CV folds are also by match."
   * "We select by log loss because xG is used as a probability. LR has the lowest test log loss (0.2564 vs
     0.2571); the AUCs differ by 0.001. LR is also faster (39 s vs 126 s) and interpretable: distance −0.94,
     angle +0.52."
   * "We fitted k = 3 to 8 on standardised per-90 features and picked the best silhouette: k = 3 (0.407). The
     labels come from each centre's highest z-scores: defenders, ball-winners, attackers."
9. **Practical tasks.** Explain every line of `prob_metrics`; read the calibration table; run
   `python src/player_roles.py --leagues PL` (about 25 s); explain why the scaler is needed.
10. **Connections.** Uses Member 1's shot features and Member 2's `player_season`; results feed
    Member 5's pages and slides; Member 3 uses the predictions in notebook §9b.

## Member 5: dashboard, integration, testing and presentation

1. **Main responsibility.** The dashboard, putting all parts together, the tests, the slides and the live
   demo.
2. **Files and folders.** `dashboard/app.py`, `gold_data.py`, `theme.py`, `clubs.py`, `pitch.py`,
   `dashboard/assets/crests/`, `.streamlit/config.toml`, `scripts/fetch_crests.py`, `tests/` (especially
   `test_dashboard.py`, `test_dashboard_app.py`, `test_fetch_crests.py`), `presentation/`,
   `docs/FINAL_DEMO_GUIDE.md`, `report/figures/`.
3. **Functions to understand.** `app.py`: `load` (with `st.cache_data`), the sidebar filter, `page_*` (one per
   page), `league_picker`; `gold_data.read_gold`; `theme.style`, `kpis`; `clubs.crest_uri` (local crest or
   initials).
4. **Technical contribution (evidence).** 7 pages with KPIs, charts and filters; offline by design; 118
   tests (AppTest renders every page for every league). *To fill in.*
5. **What to explain.** The dashboard slides (overview, page by page); the live-demo transition; the closing.
6. **Demo responsibility.** Drives the live demo (`docs/FINAL_DEMO_GUIDE.md` §5) and owns the backup plan.
7. **Expected questions.**
   * How does the dashboard get its data? Does it run Spark?
   * How do you know the dashboard numbers are right?
   * What happens if a table is missing?
8. **Strong answers.**
   * "It reads the gold Parquet files that Spark wrote, with pandas, and caches them with `st.cache_data`.
     It does not start Spark: heavy work is done once in the pipeline, so the dashboard opens instantly."
   * "Every KPI is an aggregate of a gold table or a field of a report JSON, so it can be traced. The tests
     feed small known tables to the data functions and check the result (for example, the findings sentences),
     and render every page for every league without errors. We also checked the KPIs against the reports by
     hand: 1,517 matches and 5,321,459 events, as in the quality report."
   * "`read_gold` returns an empty table (tested), and the app then shows a setup message naming the script to
     run (`app.py:114`) instead of crashing. Filters with no result show an info message (tested in
     `test_empty_states_do_not_crash`)."
9. **Practical tasks.** Start the dashboard; run `pytest -q`; add a league filter and explain the code path;
   explain the crest fallback; switch to the backup screenshots.
10. **Connections.** Shows everyone's output: Member 1 (Data Quality), Member 2 (tables, Match Center), Member 3
    (Overview, Findings), Member 4 (xG Analytics, roles).

---

## What all five members must understand

Every member must be able to answer these without help (see `docs/PROJECT_MASTER_GUIDE.md`):

1. **The idea:** use Spark on a full season of four leagues' event data to find what goes with winning,
   build an xG model and find player roles.
2. **The dataset:** StatsBomb Open Data 2015/16; 1,517 matches; 5,321,459 events; 3,038 JSON files, 4.3 GB;
   3 Ligue 1 matches missing.
3. **Preprocessing:** R1–R10; R9 = 0 score mismatches; R10 fixed Ligue 1 names; nulls handled by meaning.
4. **Spark architecture:** local mode, driver and executors, lazy plans, partitioned Parquet, broadcast joins,
   Spark SQL, window functions, higher-order functions, MLlib.
5. **Pipeline:** raw → bronze → silver → gold → dashboard; each stage is a script reading the previous layer.
6. **EDA:** chance quality beats possession (r 0.89 vs 0.64); home advantage; late goals; distance.
7. **ML:** xG = probability of a goal; LR AUC 0.800, log loss 0.256, split by match; KMeans k = 3 by silhouette.
8. **Dashboard:** 7 pages, reads gold files, no Spark, findings computed live.
9. **Main results:** the numbers above, and the limitations.

## Suggested presentation split (slide numbers of `Football_Spark_Analytics_Final.pptx`)

| Slides | Speaker |
|---|---|
| Title, team, problem, objectives | Member 5 (opens) |
| Dataset, scale, collection, preprocessing | Member 1 |
| Spark architecture, PySpark usage, pipeline | Member 2 |
| EDA, findings | Member 3 |
| xG method and evaluation, KMeans and results | Member 4 |
| Dashboard pages, live demo, conclusion, contributions | Member 5 (with Member 3 for the findings) |
