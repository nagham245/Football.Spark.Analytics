# Final project audit

Audit of the repository against `Project Requirements.docx` and the 20-mark grading rubric, on
12 Dec 2026, at commit `bcfbab1` on the default branch `claude/project-thread-x2qooa`.

**How it was checked.** Every number below was read from the code, the Parquet data or the committed reports,
not from the README. The pipeline output used is the full four-league run that is in this cloud workspace
(`data/processed`, rebuilt from a fresh download on 12 Dec 2026). Every data-quality total in it matches the
committed Windows reports. All checks ran in a **Linux cloud container**. None of them were run on the team's
Windows PC. Items marked *Windows* still need to be run there once.

The rubric PDF was not attached to this request. The rubric weights used below come from the request itself
and from the rubric text used in the earlier audit (`docs/RUBRIC_AUDIT.md`).

## 1. Verified project facts

| Fact | Value | Source of truth |
|---|---|---|
| Data | StatsBomb Open Data, 2015/16: Premier League, La Liga, Serie A, Ligue 1 | `src/config.py` (`LEAGUES`) |
| Raw files | 3,038 JSON files, 4.3 GB | `scripts/download_statsbomb.py`, `data/raw` |
| Matches | **1,517** (380 + 380 + 380 + 377; 3 Ligue 1 matches are not published) | `gold/league_comparison`, quality report |
| Events | **5,321,459** (PL 1,313,773 · LL 1,295,354 · SA 1,353,739 · L1 1,358,593) | `reports/data_quality_PL_LL_SA_L1.json` |
| Teams / players | 80 clubs; 2,681 player-team seasons; 1,251 outfield players with 900+ minutes | `gold/league_table`, `gold/player_season`, `gold/player_roles_*` |
| Shots | 37,888 shots; 37,488 non-penalty shots used by the xG model | `gold/shots_map`, `reports/model/xg_metrics_PL_LL_SA_L1.md` |
| Champions | Leicester City 81 pts · Barcelona 91 · Juventus 91 · Paris Saint-Germain 93 (from 37 published matches) | `gold/league_table` |
| xG model (test set, 302 held-out matches, 7,508 shots) | Logistic regression: ROC-AUC **0.800**, PR-AUC 0.383, log loss **0.2564**, Brier 0.0726. GBT 0.801 / 0.2571, RF 0.790 / 0.2658, constant baseline 0.500 / 0.3169, StatsBomb xG benchmark 0.811 / 0.2503 | `reports/model/xg_metrics_PL_LL_SA_L1.md` |
| Model selected | Logistic regression (lowest test log loss) | same |
| KMeans | k = 3 chosen by silhouette (0.407; k = 4: 0.380 … k = 8: 0.294); clusters of 479 / 481 / 291 players | `reports/model/player_roles_PL_LL_SA_L1.md` |
| Headline findings (recomputed) | points vs xG difference r = 0.889 (vs possession r = 0.639); 44.1% of non-penalty shots with no opponent in the shooting cone were scored (overall 9.5%); the most goals come from 75–90+ min (918 of 3,997); home win % 41–48% in every league | gold tables, silver shots |

The historical figures (1,517 matches, about 5.3 M events, LR xG, KMeans) are confirmed.

## 2. What is implemented and working

| Area | What exists | Verified by |
|---|---|---|
| Data collection | `scripts/download_statsbomb.py`: parallel download, JSON validation, `.part` then rename, resumable | full 4.3 GB download in the cloud |
| Bronze | `src/bronze.py`: native Spark JSON read with stored schemas, `input_file_name()` match ids, broadcast join to match keys, schema-drift check, partitioned Parquet | `tests/test_bronze.py`; the run |
| Cleaning and quality | `src/clean.py`: rules R1–R10, dedupe, clipping, null handling, team-name standardisation, per-league quality report, missing-value table, score check (0 mismatches) | `tests/test_clean.py`; reports reproduced exactly |
| Spark analytics | `src/analytics.py`: Spark SQL on temp views, window functions, joins, aggregations, 11 gold tables | `tests/test_analytics.py` (`test_league_table_points_and_rank`, `test_team_form_windows`) |
| Spark MLlib xG | `src/xg_model.py`: Pipeline, match-hash split, `CrossValidator` with `foldCol`, 3 models + 2 benchmarks, calibration | `tests/test_xg_model.py`; LR metrics identical to 4 decimals in the re-run |
| Spark MLlib KMeans | `src/player_roles.py`: StandardScaler, KMeans k = 3…8, silhouette | `tests/test_player_roles.py`; identical clusters in the re-run |
| EDA | `notebooks/02_eda.ipynb` (built by `scripts/build_eda_notebook.py`) | re-executed with 0 errors |
| Dashboard | `dashboard/app.py`, 7 pages: Overview, Leagues & Teams, Scouting Center, Match Center, xG Analytics, Data Quality, Findings; title and description, KPIs, Plotly charts, sidebar and per-page filters; findings computed from data | `tests/test_dashboard.py`, `tests/test_dashboard_app.py` (AppTest on every page and league); Playwright browser check (0 exceptions, 0 console errors) |
| Club crests | `dashboard/clubs.py`: uses a local crest file when present, otherwise an initials badge; flags as inline SVG; no web requests | `tests/test_dashboard.py::test_club_badges_and_flags` |
| Crest fetcher | `scripts/fetch_crests.py`: identity checks, Commons first, then the club's own Wikipedia infobox; retries, resume, attribution, contact sheet | `tests/test_fetch_crests.py` (33 offline tests) |
| Windows scripts | `scripts/setup_env.ps1`, `scripts/run_windows.ps1`, `requirements-lock.txt` | earlier Windows run by the team (reports committed) |
| Report and docs | `report/REPORT.md`, `README.md`, `docs/ARCHITECTURE.md`, `docs/DEFENSE_GUIDE.md`, `WHAT_WE_CHANGED.md` | read and cross-checked with the data |
| Tests | 14 test files | **118 passed, 1 skipped** in 105 s (the skip is the "all 80 crests committed" test) |

## 3. Incomplete

| Item | Status | What is needed |
|---|---|---|
| Final presentation | `presentation/Football_Spark_Analytics.pptx` has 13 slides, but its dashboard pictures predate the redesign and its team slide has placeholders. `presentation/Football_Spark_Analytics_Final.pptx` does not exist | build it (Phase 3) |
| Team information | names, student IDs and real contributions are not in the repo (README, report §9 and the defense guide use placeholders). The README team table lists 6 roles for a team of 5 | the team must fill in Member 1–5 |
| Club crests | 26 genuine crests exist only on the team PC; 54 are still to be fetched; none are in the repo, so the dashboard here shows initials badges | run `scripts/fetch_crests.py` on Windows; decide whether to commit them (licensing, §6) |
| Windows check of the latest dashboard | the redesign, flags and crest wiring (PRs 1–3) were tested only in the cloud | open all 7 pages once on Windows |
| Rehearsal | not something the repo can show | team task |

## 4. Broken or inaccurate

No broken code was found: all tests pass, the pipeline re-runs end to end, and the dashboard opens every page
without errors. These documentation problems were found:

| Problem | Where | Fix |
|---|---|---|
| Setup tells users to check out `claude/project-thread-5zythg` "or main, once merged". There is no `main` branch; the default branch is `claude/project-thread-x2qooa` and already contains everything | `README.md` step 1 | point to the default branch (Phase 2) |
| Team table has 6 roles; the team has 5 members | `README.md` Team section | 5 members, linked to the task distribution (Phase 2/9) |
| Older audit and defense guide will be superseded by the new documents; risk of two versions disagreeing | `docs/RUBRIC_AUDIT.md`, `docs/DEFENSE_GUIDE.md` | add a pointer to the new files |
| Original project's deck and docs (La Liga 2020/21, 35 matches) sit next to ours | `docs/slides/presentation.pptx`, `docs/methodology.md`, `docs/results.md`, `docs/reproduction_guide.md`, `docs/dataset_overview.md`, `docs/limitations.md` | the five `.md` files already say "Original baseline". Keep them for attribution; never present their numbers as ours |
| Baseline modules `src/ingestion.py`, `transformations.py`, `streaming.py`, `ml_pipeline.py` are not part of the current pipeline | `src/` | already labelled in the README. Do not claim Structured Streaming as part of the current pipeline |

## 5. Requirements coverage

| Requirement (`Project Requirements.docx`) | Status |
|---|---|
| Team of 5–7 | team of 5, but names are missing in the repo |
| Data collection with source | PASS: StatsBomb Open Data, link and attribution in README, report and dashboard footer |
| Preprocessing: inspect, clean, missing values | PASS: R1–R10, per-league quality report and missing-value table |
| Meaningful Spark use | PASS: DataFrames, filters, aggregations, joins (including broadcast), Spark SQL, windows, higher-order functions, MLlib |
| EDA with patterns | PASS: notebook and Findings page |
| Analytical / ML method, evaluated | PASS: xG (3 models, held-out matches, 4 metrics, calibration) and KMeans (silhouette) |
| Dashboard: title, description, KPIs, charts, filters, findings, model results | PASS |
| Deliverables: code, dataset link, dashboard, report, presentation, README | PASS except the final presentation (Phase 3) |

The detailed mapping with file paths and line numbers is in `docs/REQUIREMENTS_TRACEABILITY.md`.

## 6. Club crests and licensing

* The repository is **public**. Commons crests have free licences. Crests taken from Wikipedia infoboxes are
  mostly **non-free logos** (fair use on Wikipedia), and all crests are club trademarks.
* Nothing has been committed. The fetcher writes `ATTRIBUTION.md` with the source and licence of each file.
  Committing non-free logos needs the team's explicit approval.
* The dashboard works without crests (initials badge) and with any subset of them.

## 7. Before the defense, in priority order

1. Fill in team names and real contributions (Member 1–5 placeholders).
2. Build the final presentation from fresh screenshots, with speaker notes.
3. Run the crest fetcher on Windows, check the contact sheet, decide on committing.
4. On Windows: `pytest -q`, start the dashboard, click through the 7 pages using the demo guide.
5. Rehearse with the demo guide and the individual defense questions.
