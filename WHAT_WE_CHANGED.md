# What we changed – Project A (Big Data)

Base project: [Senaye2003/soccer-spark-analysis](https://github.com/Senaye2003/soccer-spark-analysis) (MIT), cloned at commit `6851aa6` (2026-06-19).

**Rule:** every edit to this repo gets one row, added in the same commit as the edit. Newest at the bottom.
- **Who:** the team member responsible.
- **Why:** the reason, i.e. the requirement it serves (A1–A7) or the problem it fixes.
- This log feeds section 8 of `report/REPORT.md` and answers the viva question "What did YOU change?"

| Date | File | Change | Why | Who |
|---|---|---|---|---|
| 2026-12-02 | `scripts/setup_env.ps1` (new) | Windows environment script: JAVA_HOME, PYSPARK_PYTHON → venv, SPARK_LOCAL_DIRS=C:\sparktmp, 4 GB driver memory, 8 shuffle partitions, HADOOP_HOME | Original only documents macOS setup; Windows needs these to run Spark locally (A7 reproducibility) | _setup (AI-assisted), reviewed by …_ |
| 2026-12-02 | `scripts/run_windows.ps1` (new) | PowerShell version of `run.sh` that stops at the first failing stage | `run.sh` is bash-only (A7 run instructions) | _setup (AI-assisted), reviewed by …_ |
| 2026-12-02 | `report/REPORT.md` (new) | Report skeleton with all required sections | A7 deliverable: report | _…_ |
| 2026-12-02 | `WHAT_WE_CHANGED.md` (new) | This log | Track our own contributions | _…_ |
| 2026-12-02 | git remotes | Team repo `aaaah969/football-spark-analytics` (public) is `origin`; original repo kept as `upstream` | Our own versioned copy, with original history and credit preserved | _…_ |
| 2026-12-02 | `docs/PROJECT_PLAN.md` (new) | Team plan for both projects: repo choice, gap analysis, 10-day schedule, viva questions | Shared roadmap; one source of truth for the team | _…_ |
| 2026-12-02 | `README.md` (rewritten); original moved to `docs/ORIGINAL_README.md` | New README: overview, feature status, architecture, structure, Windows/macOS quick start, troubleshooting, data terms, credits | A7: README with setup/run instructions and attribution; original kept for credit | _…_ |
| 2026-12-02 | `CONTRIBUTING.md`, `.github/` templates (PR, task, bug) | Team workflow: branches, Conventional Commits, PR review, change-log rule | Organised teamwork; every change traceable for the viva | _…_ |
| 2026-12-02 | `.github/workflows/tests.yml` (new) | CI: runs pytest with Java 17 + Python 3.11 on every push/PR | Proof the code runs on a clean machine (A7 reproducibility) | _…_ |
| 2026-12-02 | `requirements.txt` | Version ranges; added pyarrow, plotly, streamlit, requests | Reproducible install; dashboard dependencies | _…_ |
| 2026-12-02 | `.gitignore`, `.gitattributes` | Ignore raw/silver data, Spark metastore files and local config; normalise line endings | Keep data and clutter out of git | _…_ |
| 2026-12-02 | `notebooks/*.ipynb` (5 files removed) | Deleted empty 2-byte placeholder notebooks from the original | They contained nothing (`{}`) and could not be opened | _…_ |
| 2026-12-02 | `LICENSE` | Added a modifications copyright line; original notice kept | MIT requires keeping the original notice | _…_ |
| 2026-12-02 | `scripts/download_statsbomb.py` (new) | Resumable, multi-threaded downloader for StatsBomb open data (PL 2015/16 + La Liga 2020/21 matches, events, lineups); atomic writes, retries, JSON validation; stdlib only | A1: scale from 35 to 415 matches; raw JSON is read by Spark directly instead of via pandas on the driver | _setup (AI-assisted), reviewed by …_ |
| 2026-12-02 | `requirements-lock.txt` (new) | Exact versions from a working local install (`pip freeze`): pyspark 4.0.5, pandas 3.1.2, streamlit 1.68.0, statsbombpy 1.22.0 … | A7 reproducibility: everyone installs the same versions; tests pass locally (9/9, Java 21, Windows) | _setup (AI-assisted), reviewed by …_ |
| 2026-12-02 | `WHAT_WE_CHANGED.md`, `docs/PROJECT_PLAN.md` | Repo visibility corrected from "private" to "public" | Team decided to keep the repos public; docs must match GitHub | _…_ |
| 2026-12-02 | `src/*.py`, `tests/*.py`, `run.sh`, `scripts/setup_env.ps1`, `scripts/download_statsbomb.py` | Added explanation comments (every added line starts with `# >>`): file headers with pipeline position, weak points and planned changes; inline notes on key Spark/ML ideas. No code changed | Every team member can explain any file in the viva; marks the code we will change (A-M1, A-M3, A-M4) | _setup (AI-assisted), reviewed by …_ |
| 2026-12-03 | `scripts/download_statsbomb.py` | Retry when a connection drops mid-file (`IncompleteRead`); temp file name includes the process id | First full run lost 4 of 830 files (3 dropped connections, 1 clash between two runs at once); rerun completed all 830 | _setup (AI-assisted), reviewed by …_ |
| 2026-12-03 | `scripts/run_windows.ps1` | Judge each stage by its exit code; no longer stop on Java warnings written to stderr | Windows PowerShell 5.1 turned a harmless Java warning into a fatal error, so stage 1 never ran | _setup (AI-assisted), reviewed by …_ |
| 2026-12-03 | `scripts/make_ca_bundle.py` (new), `scripts/setup_env.ps1`, `.gitignore`, `README.md` | CA bundle = certifi + Windows-trusted roots; `setup_env.ps1` sets `REQUESTS_CA_BUNDLE` when it exists; `.certs/` ignored; troubleshooting rows | Avast HTTPS scanning made statsbombpy fail with CERTIFICATE_VERIFY_FAILED; this keeps certificate checks ON | _setup (AI-assisted), reviewed by …_ |
| 2026-12-03 | `docs/BASELINE_RUN.md` (new) | Day 1 run of the original pipeline: 139,030 events and Messi +7.13 reproduce exactly; model AUC 0.764 vs published 0.80; team checklist | "Before" numbers for the report; shows why a random shot split is not reproducible | _…_ |
| 2026-12-12 | `scripts/download_statsbomb.py`, `.gitignore` | Default is now Premier League 2015/16 only; `--leagues PL LL SA L1` adds La Liga, Serie A, Ligue 1 2015/16; La Liga 2020/21 removed from defaults; processed data ignored | Dataset decision (Phase 2): StatsBomb 2015/16, four comparable full seasons, PL first | _AI-assisted (Claude), to be reviewed by …_ |
| 2026-12-12 | `src/config.py`, `src/utils.py`, `src/schemas/*.json` (new) | Central paths/leagues config with env overrides; `get_spark()` with laptop settings; stored Spark schemas for events, lineups, matches | Reproducible, schema-explicit Spark reads; Windows-friendly configuration | _AI-assisted (Claude), to be reviewed by …_ |
| 2026-12-12 | `src/bronze.py` (new) | Native Spark JSON ingestion (multiLine, explicit schema, `input_file_name`, broadcast join), partitioned Parquet, schema-drift check | Replaces the statsbombpy → pandas → Spark route of `src/ingestion.py`, which loaded everything on the driver (requirement: meaningful Spark use) | _AI-assisted (Claude), to be reviewed by …_ |
| 2026-12-12 | `src/clean.py` (new) | Silver tables (events, shots, passes, matches, player minutes), cleaning rules R1–R9, freeze-frame shot features, data-quality report | Preprocessing requirement; every rule counted, nothing assumed | _AI-assisted (Claude), to be reviewed by …_ |
| 2026-12-12 | `src/analytics.py` (new) | Gold tables with Spark SQL and window functions: league table, team match stats, form, home/away, league comparison, player season, goal timing, shot zones, shot map, pass network; saved broadcast-join plan | Spark analysis requirement (aggregation, joins, SQL) | _AI-assisted (Claude), to be reviewed by …_ |
| 2026-12-12 | `src/xg_model.py` (new) | MLlib xG model: LR vs RF vs GBT, CrossValidator with match-based folds, StatsBomb xG only as benchmark, calibration and metrics report | ML requirement with proper evaluation; fixes the original random shot split and xG leakage | _AI-assisted (Claude), to be reviewed by …_ |
| 2026-12-12 | `dashboard/` (new), `.streamlit/config.toml` | Streamlit dashboard (7 pages) reading gold tables; StatsBomb attribution; telemetry off | Dashboard requirement | _AI-assisted (Claude), to be reviewed by …_ |
| 2026-12-12 | `notebooks/02_eda.ipynb`, `scripts/build_eda_notebook.py` (new) | EDA notebook, aggregations in Spark, figures saved to `reports/figures` | EDA requirement | _AI-assisted (Claude), to be reviewed by …_ |
| 2026-12-12 | `requirements.txt`, `requirements-lock.txt` | pyspark 4.0.5, pandas < 3 (PySpark 4.0 does not support pandas 3), Jupyter added; lock compiled for Windows / Python 3.13 with the tested versions | The previous lock pinned pandas 3.1.2, which PySpark 4.0 does not support | _AI-assisted (Claude), to be reviewed by …_ |
| 2026-12-12 | `scripts/setup_env.ps1`, `scripts/run_windows.ps1`, `run.sh`, `Makefile` | D: paths (JDK 17, Hadoop 3.4.1 helpers, `D:\spark-temp`), new stage order with `-Leagues`, `-SkipDownload`, `-Quick`; original pipeline kept as `make baseline` | Run instructions for the target Windows machine | _AI-assisted (Claude), to be reviewed by …_ |
| 2026-12-12 | `.github/workflows/tests.yml` | CI on Python 3.13, also on `claude/**` branches | Match the local Python version | _AI-assisted (Claude), to be reviewed by …_ |
| 2026-12-12 | `src/player_roles.py` (new) | MLlib KMeans player roles, k by silhouette, data-driven labels | Question 5 of the project; second ML technique | _AI-assisted (Claude), to be reviewed by …_ |
| 2026-12-12 | `src/clean.py` (R10) | One canonical team name per team id | Found when adding Ligue 1: Marseille and Caen spelled two ways broke the score check (14 matches); now 0 | _AI-assisted (Claude), to be reviewed by …_ |
| 2026-12-12 | `data/README.md` (new), `data/external.txt` (removed) | Dataset description, StatsBomb attribution and terms, medallion layers | Dataset deliverable with attribution | _AI-assisted (Claude), to be reviewed by …_ |
| 2026-12-12 | `tests/test_bronze.py`, `test_clean.py`, `test_analytics.py`, `test_xg_model.py`, `test_player_roles.py`, `test_dashboard.py` (new) | Unit tests for every new stage; original tests kept | Proof that each stage works | _AI-assisted (Claude), to be reviewed by …_ |
| 2026-12-12 | `README.md`, `report/REPORT.md`, `presentation/`, `docs/*.md` | README rewritten for the new pipeline and Windows D: setup; report filled from our outputs; new slides and demo script; original docs marked as baseline | Report, presentation and README deliverables | _AI-assisted (Claude), to be reviewed by …_ |
| 2026-12-12 | `reports/` (new, generated) | Data-quality reports, model metrics, figures and Spark plans from our run | Evidence for every number in the report | _AI-assisted (Claude), to be reviewed by …_ |
| 2026-12-12 | `src/clean.py`, `tests/test_clean.py`, `reports/data_quality_*`, `reports/missing_values_*` (new) | Quality report per league for every check; duplicate match id and lineup checks; per-column missing-value table; clipping keeps null locations (37,460 non-spatial events had become (0,0)) | Rubric A asks for missing values, duplicates and quality per league; bug fix | _AI-assisted (Claude), to be reviewed by …_ |
| 2026-12-12 | `dashboard/app.py`, `dashboard/theme.py` (new), `dashboard/gold_data.py`, `dashboard/pitch.py`, `.streamlit/config.toml` | Football broadcast redesign: dark theme, scoreboard, player cards, Scouting Center, Match Center, xG Analytics, per-league Data Quality, data-driven findings | Rubric D/E: professional, presentation-ready dashboard | _AI-assisted (Claude), to be reviewed by …_ |
| 2026-12-12 | `tests/test_dashboard.py`, `tests/test_dashboard_app.py` (new) | Render tests for every league, filters, empty states and selectors; unit tests for new loaders and findings | Proof the dashboard works | _AI-assisted (Claude), to be reviewed by …_ |
| 2026-12-12 | `docs/ARCHITECTURE.md`, `docs/DEFENSE_GUIDE.md`, `docs/RUBRIC_AUDIT.md` (new); `README.md`, `report/REPORT.md`, `presentation/DEMO_SCRIPT.md`, `report/figures/` | Technical documentation, defense Q&A, rubric audit; per-league quality tables; new screenshots | Rubric F and deliverables | _AI-assisted (Claude), to be reviewed by …_ |
| 2026-12-12 | `notebooks/02_eda.ipynb`, `scripts/build_eda_notebook.py` | Prints the silver path relative to the repo instead of an absolute temp path; re-executed (outputs unchanged) | Reproducibility, no machine-specific paths | _AI-assisted (Claude), to be reviewed by …_ |
| 2026-12-12 | `dashboard/app.py`, `dashboard/theme.py`, `dashboard/clubs.py` (new), `dashboard/gold_data.py`, `dashboard/assets/crests/README.md` (new), `tests/test_dashboard.py` | Less text (one-line heroes, short chart titles, tooltips, expanders), KPI icons and hierarchy, league flags, club badges in club colours with optional local crest files, compact league cards with champion badge, crests in table, head to head, Match Center and scouting cards | Presentation polish requested for the demo | _AI-assisted (Claude), to be reviewed by …_ |

## Environment changes outside the repo (not committed)

Target machine from 2026-12-12 (the earlier rows below describe a teammate's setup):

| Date | What | Why |
|---|---|---|
| 2026-12 (setup phase) | Temurin JDK 17.0.21.1+2 (ZIP, SHA-256 and GPG verified) in `D:\Tools\Java` | PySpark 4.0 needs Java 17 |
| 2026-12 (setup phase) | Python 3.13.17 (per user) and `D:\Football.Spark.Analytics\.venv` | Project runtime |
| 2026-12 (setup phase) | `winutils.exe` + `hadoop.dll` built from the verified Apache Hadoop 3.4.1 source release into `D:\Tools\hadoop-3.4.1\bin` (SHA-256 in `SHA256SUMS.txt`) | Parquet writes on Windows, no third-party binaries |

Earlier setup:

| Date | What | Why |
|---|---|---|
| 2026-12-02 | `.venv` with Python 3.11 + PySpark 4.0.x (Java 21 already installed) | PySpark 4 supports Java 17/21 |
| 2026-12-02 | `C:\hadoop\bin\winutils.exe` + `hadoop.dll` (hadoop-3.3.6, from cdarlint/winutils; git blob hash checked against GitHub) | Spark needs them to write files on Windows |
| 2026-12-02 | Installed `requirements.txt` into `.venv` (`pip check`: no broken requirements) | Local runs and tests |
| 2026-12-03 | `data/raw/`: 415 matches (380 Premier League 2015/16 + 35 La Liga 2020/21), 830 files, 1.2 GB; all valid JSON. Spark reads 1,452,803 events in 36 s | Raw input for the Spark pipeline, verified |
