# Requirements traceability matrix

Every requirement from `Project Requirements.docx` and every criterion of the 20-mark rubric is mapped to the
code or file that satisfies it. **Status is based on the implementation, not on what the documentation says:**
each PASS was checked by reading the code and running a test, a script or the dashboard (in the Linux cloud
workspace, 12 Dec 2026, default branch `claude/project-thread-x2qooa`). *Windows* means the item still has to
be run once on the team PC.

Status: **PASS** (implemented and verified) · **PARTIAL** (implemented but something is outstanding) ·
**MISSING**.

## 1. Requirement-by-requirement matrix

| # | Requirement | File path | Function / class / section (lines) | Evidence | Verification method | Status | Remaining action |
|---|---|---|---|---|---|---|---|
| 1 | Team of 5–7 students, team information | `README.md`, `report/REPORT.md` | README "Team" (§ Team); report §9 | 5 members planned, with placeholders Member 1–5 | read | **PARTIAL** | add names, IDs and real contributions |
| 2 | Project idea / problem definition | `report/REPORT.md`, `README.md` | report §1 Problem (16–30); README Overview | 3 questions, 6 objectives | read | PASS | — |
| 3 | Dataset source documented | `README.md`, `data/README.md`, `report/REPORT.md` | README Credits; report §2 (31–49) | link to github.com/statsbomb/open-data, licence, attribution | read | PASS | — |
| 4 | Data collection | `scripts/download_statsbomb.py` | `main` (81), `fetch` (43), `save` (64) | 3,038 files, 4.3 GB, validated, resumable | full download run | PASS | — |
| 5 | Data inspection | `src/bronze.py`; `notebooks/02_eda.ipynb` | `schema_drift` (81); notebook §1–2 | stored schemas, drift check (no drift), volume per league | run + notebook executed (0 errors) | PASS | — |
| 6 | Data preprocessing / cleaning | `src/clean.py` | `clean_events` (123), `dedupe_events` (71), `standardise_team_names` (107), `build_shots` (160), `build_passes` (204), `run` (443) | rules R1–R10 | `tests/test_clean.py` (11 tests); pipeline run | PASS | — |
| 7 | Missing-value handling | `src/clean.py`; `reports/missing_values_PL_LL_SA_L1.json` | `_clip` (51), R4/R6 in `build_passes`/`clean_events`, `missing_values` (392), `MISSING_COLUMNS` (280) | per-column, per-league null counts; nulls handled by meaning | `test_missing_location_stays_null`, `test_null_pass_outcome_recoded_complete`, `test_null_under_pressure_means_false…` | PASS | — |
| 8 | Duplicates / validation | `src/clean.py` | `duplicate_ids` (66), `score_mismatches` (299), `quality_report` (315) | 0 duplicate events, matches, lineups; R9 0 mismatches | `test_duplicates_dropped`; quality report | PASS | — |
| 9 | Meaningful Spark use | `src/bronze.py`, `src/clean.py`, `src/analytics.py`, `src/xg_model.py`, `src/player_roles.py` | whole pipeline | all heavy processing in Spark; pandas only on gold | code reading; run | PASS | — |
| 10 | DataFrames | all `src/*.py` | e.g. `bronze.read_per_match` (64) | DataFrame API throughout | tests run on a local SparkSession (`tests/conftest.py`) | PASS | — |
| 11 | Filtering | `src/clean.py`, `src/analytics.py`, `src/xg_model.py` | `clean.run` (446, partition filter), `build_shots` (161), `model_frame` (71), `player_roles.prepare` (40) | partition pruning visible in the plan | `reports/spark_plans/shots_x_matches_join.txt` (`PartitionFilters`) | PASS | — |
| 12 | Aggregations / grouping | `src/analytics.py`, `src/clean.py` | `team_match_stats` (76), `player_season` (187), `_by_league` (288) | grouped and conditional aggregations | `tests/test_analytics.py` | PASS | — |
| 13 | Joins | `src/bronze.py`, `src/clean.py`, `src/analytics.py` | `read_per_match` (broadcast), `score_mismatches`, `team_match_stats`, `player_season`, `shots_map` (249) | 8 joins incl. broadcast and self-join | plan file (`BroadcastHashJoin`); `reports/benchmarks.md` | PASS | — |
| 14 | Spark SQL | `src/analytics.py` | `league_table` (55), `home_away` (133), `league_comparison` (154) | temp views + SQL with `RANK() OVER`, CTEs | `test_league_table_points_and_rank` | PASS | — |
| 15 | Window functions (extra) | `src/analytics.py`, `src/clean.py` | `team_form` (103), `team_match_stats` (possession), `dedupe_events`, `build_player_minutes` (249) | rank, cumulative, rolling, row_number | `test_team_form_windows` | PASS | — |
| 16 | EDA with patterns | `notebooks/02_eda.ipynb` | sections 1–10 | r = 0.889 points vs xGD; home win 41–48%; conversion by distance | notebook executed, 0 errors; numbers recomputed | PASS | — |
| 17 | Analytical / ML method | `src/xg_model.py`, `src/player_roles.py` | `candidates` (97), `run` (136); `fit` (50) | LR, RF, GBT (MLlib); KMeans | `tests/test_xg_model.py`, `tests/test_player_roles.py` | PASS | — |
| 18 | Model evaluation | `src/xg_model.py`; `reports/model/` | `prob_metrics` (114), `calibration` (129); silhouette in `fit` | test AUC 0.800, PR-AUC 0.383, log loss 0.2564, Brier 0.0726; benchmarks; silhouette per k | `test_prob_metrics_perfect_and_constant`, `test_calibration_bins`; reports | PASS | — |
| 19 | Dashboard: title and description | `dashboard/app.py` | `page_overview` hero (157); page config (48) | "Football Spark Analytics" + description | AppTest; browser | PASS | — |
| 20 | Dashboard: KPIs | `dashboard/app.py` | `th.kpis` calls (163, 267, 684, 811, 572) | KPI rows on 5 pages | AppTest; values checked against the reports | PASS | — |
| 21 | Dashboard: charts | `dashboard/app.py` | Plotly charts on every page | about 20 charts | AppTest; browser (0 console errors) | PASS | — |
| 22 | Dashboard: interactive filters / selections | `dashboard/app.py` | sidebar multiselect (129), `league_picker` (145), selectboxes per page | league, team, player, match, metric, role axes, model run | `tests/test_dashboard_app.py` (every league, one-league filters, comparisons, selectors) | PASS | — |
| 23 | Dashboard: findings | `dashboard/app.py`, `dashboard/gold_data.py` | `page_findings` (891), `insights` (143) | computed at run time | `test_insights_are_computed_from_inputs` | PASS | — |
| 24 | Dashboard: model results | `dashboard/app.py` | `page_xg` (669); roles in `page_players` (502) | metrics, calibration, features, our xG vs StatsBomb; KMeans | AppTest; browser | PASS | — |
| 25 | Source code | `src/`, `dashboard/`, `scripts/`, `notebooks/` | — | complete, MIT licence, history preserved | `pytest -q`: 118 passed, 1 skipped | PASS | — |
| 26 | Dataset or working link with attribution | `README.md`, `data/README.md` | Credits; download script | link + script to rebuild; data not committed (4.3 GB) | read; download run | PASS | — |
| 27 | Working interactive dashboard | `dashboard/app.py` | `streamlit run dashboard\app.py` | 7 pages | cloud: AppTest + Playwright | **PARTIAL** | *Windows*: open all 7 pages once (demo guide §4) |
| 28 | Concise report | `report/REPORT.md` | §1–9 | problem, dataset, methodology, Spark usage, results, dashboard, conclusion | read; numbers cross-checked | PASS | team contributions in §9 |
| 29 | README with setup and running instructions | `README.md` | "Run it on Windows" | prerequisites, venv, `setup_env.ps1`, pipeline, dashboard, tests | read; commands match the scripts | PASS | — |
| 30 | Presentation | `presentation/Football_Spark_Analytics_Final.pptx` | — | see `docs/FINAL_DELIVERY_REPORT.md` for its final status | — | **PARTIAL** until the final deck is delivered | build final deck (Phase 3) |
| 31 | Live demo | `docs/FINAL_DEMO_GUIDE.md` | §3–7 | step-by-step script, troubleshooting, backups | every step checked in the cloud | **PARTIAL** | *Windows* rehearsal |
| 32 | Individual team defense | `docs/INDIVIDUAL_DEFENSE_PREPARATION.md`, `docs/TEAM_TASK_DISTRIBUTION.md` | per member + shared bank | 5 areas, Q&A | read | **PARTIAL** | members fill in contributions and rehearse |

## 2. The 20-mark grading breakdown

### Team evaluation: 15 marks (shared by all members)

| Criterion | Marks | Evidence | Checklist |
|---|---:|---|---|
| **Idea & Data Preprocessing** | 2 | report §1–3.2; `src/clean.py`; quality report | ☑ clear problem and objectives · ☑ dataset relevant and large · ☑ source and attribution · ☑ inspection (schemas, drift, volumes) · ☑ missing values analysed and handled · ☑ duplicates checked · ☑ validation (R9 = 0) · ☑ reproducible (`run_windows.ps1`) |
| **Apache Spark / PySpark** | 3 | `src/bronze.py`, `clean.py`, `analytics.py`, `xg_model.py`, `player_roles.py`; plan file; benchmarks | ☑ DataFrames · ☑ filtering with partition pruning · ☑ aggregations · ☑ joins incl. broadcast · ☑ Spark SQL · ☑ window functions · ☑ higher-order functions · ☑ MLlib · ☑ evidence (plan, benchmarks) · ☐ every member can explain it (rehearse) |
| **EDA & Analytical / ML Model** | 2.5 | notebook; `reports/model/`; xG Analytics page | ☑ EDA with real patterns · ☑ suitable method (xG classification, clustering) · ☑ leakage-free split · ☑ several models compared with baselines · ☑ proper metrics (AUC, PR-AUC, log loss, Brier, calibration, silhouette) · ☑ interpretation |
| **Dashboard & Deliverables** | 2.5 | `dashboard/`; report; README; code | ☑ title + description · ☑ KPIs · ☑ charts · ☑ filters · ☑ findings · ☑ model results · ☑ source code · ☑ dataset link · ☑ report · ☑ README · ☐ Windows check of the dashboard |
| **Presentation & Demo** | 5 | final deck; `docs/FINAL_DEMO_GUIDE.md` | ☐ final deck with fresh screenshots and speaker notes · ☑ demo script with timings · ☑ backup plan · ☐ rehearsal on the demo PC · ☐ team slide filled in |

### Individual defense: 5 marks per student (each member separately)

| Criterion | Marks | Preparation | Checklist per member |
|---|---:|---|---|
| Role and contribution clarity | 1.5 | `docs/TEAM_TASK_DISTRIBUTION.md`; personal explanation in `docs/INDIVIDUAL_DEFENSE_PREPARATION.md` §2–6 | ☐ *To fill in* contribution written · ☐ 1-minute explanation practised |
| Technical understanding of the Spark pipeline and code | 2 | `docs/PROJECT_MASTER_GUIDE.md` §C–F; §1 core explanations | ☐ can explain own functions from the code · ☐ can explain the whole data flow |
| Q&A responsiveness | 1.5 | shared bank §7 (36 questions) | ☐ practised with a partner · ☐ knows where to find any implementation (master guide §I) |

## 3. Outstanding items (all owned by the team)

1. Names, student IDs and personal contributions (requirements 1, 28, 32).
2. The final presentation (requirement 30).
3. A Windows run of the dashboard and the demo (requirements 27, 31).
4. Rehearsal of the presentation and the individual defense.
5. Optional: the crest decision (`dashboard/assets/crests/README.md`). It does not affect any requirement,
   because the dashboard works without crests.
