# Rubric audit (20 marks)

> Superseded by [`FINAL_PROJECT_AUDIT.md`](FINAL_PROJECT_AUDIT.md) and [`REQUIREMENTS_TRACEABILITY.md`](REQUIREMENTS_TRACEABILITY.md). Kept for history.

Audit of the repository against the course rubric, done on 12 Dec 2026 on branch
`claude/project-thread-5zythg` (based on `claude/project-thread-x2qooa`). Status:
**Complete** · **Needs verification** (done, but must be checked on the Windows machine or by the team) ·
**Incomplete** · **Missing**. Evidence points to files in this repository.

## A. Idea & data preprocessing (2 marks)

| Item | Status | Evidence |
|---|---|---|
| Clear problem definition | Complete | `report/REPORT.md` §1 (problem, 6 objectives); README "Questions we answer" |
| Dataset relevance | Complete | 4.3 GB nested JSON, 5.3 M events, multi-table joins (`report/REPORT.md` §1–2) |
| StatsBomb attribution | Complete | README Credits, `data/README.md`, report §2, footer of every dashboard page ("Data provided by StatsBomb") |
| Dataset inspection | Complete | `docs/dataset_overview.md`, notebook §1 (volume by league), stored schemas `src/schemas/` |
| Missing-value analysis and handling | Complete (improved) | New per-column, per-league null table in `reports/data_quality_PL_LL_SA_L1.md` and `missing_values_*.json`; handling decisions in Data Quality page caption and `docs/DEFENSE_GUIDE.md` §5 |
| Duplicate detection and handling | Complete (improved) | R1 duplicate event ids + new duplicate match id and duplicate lineup checks, per league: all 0 |
| Data-quality checks | Complete | R1–R10 counted per league; R9 score check = 0 in every league |
| Consistent team / league naming | Complete | R10 (33,947 Ligue 1 rows), league names from `src/config.py` via `create_map` in bronze |
| Reproducible preprocessing | Complete | `scripts/run_windows.ps1`, `run.sh`; full re-run in the cloud reproduced every quality total |

## B. Apache Spark / PySpark (3 marks)

| Item | Status | Evidence |
|---|---|---|
| DataFrames, filtering, transformations | Complete | all of `src/bronze.py`, `src/clean.py` |
| Aggregations | Complete | `src/analytics.py`, per-league quality aggregation `clean._by_league` |
| Joins | Complete | broadcast joins (bronze keys, team names, shots × matches), events × minutes (`player_season`) |
| Spark SQL | Complete | `league_table`, `home_away`, `league_comparison` on temp views |
| Window functions | Complete | `RANK`, cumulative/rolling form, possession share, longest position spell |
| Higher-order functions on nested arrays | Complete | freeze-frame features in `clean.build_shots` |
| Bronze / Silver / Gold | Complete | `docs/ARCHITECTURE.md` §1–2 |
| Spark MLlib | Complete | `src/xg_model.py` (Pipeline, CrossValidator with foldCol), `src/player_roles.py` (KMeans, ClusteringEvaluator) |
| Evidence of Spark behaviour | Complete | `reports/spark_plans/`, `reports/benchmarks.md` |

No Spark operations were added for show; the only Spark change is the per-league quality aggregation.

## C. EDA & analytical / ML model (2.5 marks)

| Item | Status | Evidence |
|---|---|---|
| EDA notebook complete and reproducible | Complete | `notebooks/02_eda.ipynb` re-executed in the cloud with 0 errors and identical outputs; paths come from `src/config.py` (no machine paths) |
| Findings supported by data | Complete | report §5.1 with figure files; dashboard findings computed at run time |
| xG methodology documented | Complete | report §3.4, `docs/ARCHITECTURE.md` §2.4, xG Analytics page |
| Training and evaluation correct | Complete | non-penalty shots, goal target, no StatsBomb xG feature, match split + match folds, `matches_in_both = 0`; `tests/test_xg_model.py` |
| Metrics reported | Complete | `reports/model/xg_metrics_PL_LL_SA_L1.md`: AUC, PR-AUC, log loss, Brier, calibration |
| Model selection justified | Complete | chosen by test log loss; LR vs GBT discussion in report §5.3 |
| Clustering explained | Complete | report §5.4, Scouting Center role cards + centroid heatmap |
| Interpretation | Complete | report §5, Findings page |

Methodology was not changed: no issue was found with it.

## D. Dashboard & deliverables (2.5 marks)

| Item | Status | Evidence |
|---|---|---|
| Title, KPIs | Complete | Overview hero + 7 KPI tiles |
| Interactive charts, tooltips | Complete | Plotly charts with custom hover text on every page |
| Filters | Complete | sidebar leagues (all pages), per-page league, team, player, minutes, position, search |
| League comparison | Complete | Overview comparison bars, league cards; Data Quality normalised comparison |
| Findings | Complete | Findings page (data-driven) |
| Source code | Complete | `src/`, `dashboard/`, `scripts/` |
| Notebook | Complete | `notebooks/02_eda.ipynb` |
| Concise report | Complete | `report/REPORT.md` |
| README with reproducibility | Complete | README "Run it on Windows" |
| Dashboard runs on the Windows machine | **Needs verification** | Tested in a Linux cloud container (browser + 34 automated render tests); must be opened on Windows once |

## E. Presentation & demo (5 marks)

| Item | Status | Evidence |
|---|---|---|
| Professional, football-themed dashboard | Complete | redesign: `dashboard/theme.py`, screenshots `report/figures/dashboard_*.png` |
| Demo script | Complete | `presentation/DEMO_SCRIPT.md`, `docs/DEFENSE_GUIDE.md` §2–3 |
| Slides | **Needs verification** | `presentation/Football_Spark_Analytics.pptx` exists; its dashboard screenshots predate the redesign and page names changed. Replace slide screenshots with `report/figures/dashboard_*.png` |
| Rehearsal | **Incomplete** | team task |

## F. Individual defense (5 marks per student)

| Item | Status | Evidence |
|---|---|---|
| Architecture explained | Complete | `docs/ARCHITECTURE.md` |
| Every pipeline stage | Complete | `docs/ARCHITECTURE.md` §2 |
| What Spark does / what the ML models do | Complete | `docs/ARCHITECTURE.md` §2.1–2.5 |
| How the dashboard reads data | Complete | `docs/ARCHITECTURE.md` §3 |
| Likely questions with answers | Complete | `docs/DEFENSE_GUIDE.md` §5 |
| Each member's contribution | **Missing** | not provided to us; placeholders in README, report §9 and `docs/DEFENSE_GUIDE.md` §6 |

## Issues found and fixed in this pass

| Issue | Fix |
|---|---|
| Data-quality report only had four-league totals; the rubric asks for per-league values | `clean.quality_report` now returns `by_league` for every check; markdown has one column per league |
| No column-level missing-value analysis | `clean.missing_values` + `reports/missing_values_<tag>.json` and a section in the markdown report |
| Duplicates only checked for event ids | duplicate match ids and duplicate lineups added (all 0) |
| Bug: 37,460 non-spatial events got location (0, 0); `null_location` reported 0 | `_clip` keeps nulls; test `test_missing_location_stays_null`. No gold table or model input changed |
| Notebook printed an absolute temp path from an earlier run | prints the path relative to the repo; re-executed |
| Dashboard looked like default Streamlit; light theme; page names did not match the brief | full redesign (7 pages renamed: Scouting Center, Match Center, xG Analytics...) |
| Dashboard render test only checked default page states | new `tests/test_dashboard_app.py`: every league on single-league pages, one-league filters, empty states, comparison, report selectors |
