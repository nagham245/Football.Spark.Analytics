<div align="center">

# ⚽ Football Spark Analytics

**Large-scale football event analytics with PySpark: from 4.3 GB of raw StatsBomb JSON to Spark SQL insights, two Spark MLlib models (expected goals and player roles) and an interactive Streamlit dashboard.**

[![Tests](https://github.com/nagham245/Football.Spark.Analytics/actions/workflows/tests.yml/badge.svg)](https://github.com/nagham245/Football.Spark.Analytics/actions/workflows/tests.yml)
![Python](https://img.shields.io/badge/Python-3.13-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-4.0.5-E25A1C?logo=apachespark&logoColor=white)
![Java](https://img.shields.io/badge/Java-17-007396?logo=openjdk&logoColor=white)
![Streamlit](https://img.shields.io/badge/Dashboard-Streamlit-FF4B4B?logo=streamlit&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-green)

*Big Data course project · runs on a Windows laptop in Spark local mode · free tools only*

</div>

---

## 📌 Overview

Every football match produces about 3,500 recorded events: passes, shots, pressures and carries, each with pitch coordinates, and for every shot a "freeze frame" of where the other players stood. This project processes **the complete 2015/16 season of four European leagues** from [StatsBomb Open Data](https://github.com/statsbomb/open-data):

| League | Matches | Events |
|---|---:|---:|
| Premier League | 380 | 1,313,773 |
| La Liga | 380 | 1,295,354 |
| Serie A | 380 | 1,353,739 |
| Ligue 1 | 377 (3 not published) | 1,358,593 |
| **Total** | **1,517** | **5,321,459** |

That is 3,038 nested JSON files (≈4.3 GB), a natural fit for Apache Spark.

**Questions we answer**

1. How big is home advantage, in goals *and* in expected goals (xG), and does it differ between leagues?
2. Which teams and players over- or under-perform the quality of their chances?
3. How does team form evolve through the season (rolling windows)?
4. Can we build our **own leakage-free xG model** with Spark MLlib, and how close does it get to StatsBomb's commercial model?
5. Which playing roles emerge when we cluster players by their per-90 actions?

## ✨ Features

| | Feature | Where |
|---|---|---|
| 🗂️ | Native Spark ingestion of nested JSON with explicit, stored schemas, `input_file_name()` for match ids, broadcast join to match keys, schema-drift check | `src/bronze.py` |
| 🧹 | Ten documented cleaning rules, each counted in a data-quality report | `src/clean.py`, `reports/data_quality_*.md` |
| 🎯 | Freeze-frame shot features with Spark higher-order array functions (`filter`, `transform`, `try_element_at`) | `src/clean.py` |
| 🔗 | Spark SQL and DataFrame analytics: league tables (`RANK`), rolling form (window frames), home/away, joins of events × matches × lineups | `src/analytics.py` |
| 🤖 | MLlib xG model: Logistic Regression vs Random Forest vs GBT, `CrossValidator` with **match-based folds**, calibration | `src/xg_model.py` |
| 🧩 | MLlib KMeans player roles, k chosen by silhouette | `src/player_roles.py` |
| 📓 | EDA notebook; aggregation in Spark, only small results to pandas | `notebooks/02_eda.ipynb` |
| 📊 | Streamlit dashboard: KPIs, filters, shot maps, xG timelines, pass networks, model evaluation | `dashboard/app.py` |
| 🧪 | Unit tests for every stage on tiny synthetic data, CI on every push | `tests/` |

## 🏗️ Architecture

```mermaid
flowchart LR
    A[StatsBomb Open Data<br/>3,038 JSON files · 4.3 GB] -->|download_statsbomb.py| R[(data/raw<br/>never modified)]
    R -->|bronze.py<br/>explicit schemas| B[(bronze<br/>Parquet, partitioned)]
    B -->|clean.py<br/>rules R1–R10| S[(silver<br/>events · shots · passes<br/>matches · player minutes)]
    S -->|analytics.py<br/>Spark SQL · windows · joins| G[(gold<br/>small tables)]
    S -->|xg_model.py<br/>MLlib + CrossValidator| G
    G -->|player_roles.py<br/>MLlib KMeans| G
    G --> D[Streamlit dashboard]
    S --> N[EDA notebook]
    G --> N
```

Spark does all heavy work and writes small **gold** tables (≈4 MB for four leagues). The dashboard and notebook read those, so they stay fast.

## 📁 Repository structure

```
Football.Spark.Analytics/
├── src/
│   ├── config.py          # paths, leagues, pitch constants (env overrides FSA_*)
│   ├── utils.py           # get_spark(): laptop-sized Spark session; schema loader
│   ├── schemas/           # stored Spark schemas for events, lineups, matches
│   ├── bronze.py          # stage 1: raw JSON -> bronze Parquet
│   ├── clean.py           # stage 2: bronze -> silver + data-quality report
│   ├── analytics.py       # stage 3: silver -> gold (Spark SQL)
│   ├── xg_model.py        # stage 4: MLlib expected-goals model
│   ├── player_roles.py    # stage 5: MLlib KMeans player roles
│   └── ingestion.py, transformations.py, streaming.py, ml_pipeline.py
│                          #   original authors' pipeline (La Liga 2020/21), kept as baseline
├── dashboard/             # Streamlit app (app.py), gold-table loaders (gold_data.py), theme.py, pitch.py
├── notebooks/02_eda.ipynb # exploratory analysis (executed, with outputs)
├── reports/               # generated: data quality, model metrics, figures, Spark plans
├── report/REPORT.md       # course report
├── docs/ARCHITECTURE.md   # technical documentation: stages, Spark, ML, dashboard data flow
├── docs/DEFENSE_GUIDE.md  # presentation flow, demo sequence, Q&A for the defense
├── docs/RUBRIC_AUDIT.md   # criterion-by-criterion audit with evidence
├── presentation/          # slides (.pptx) and demo script
├── scripts/
│   ├── download_statsbomb.py
│   ├── setup_env.ps1      # Windows: Java, Hadoop helpers, venv Python, temp dir, memory
│   └── run_windows.ps1    # Windows: run the whole pipeline
├── tests/                 # pytest, Spark local[1]
├── data/README.md         # dataset, attribution, layers
├── WHAT_WE_CHANGED.md     # every change vs the original project
└── requirements.txt, requirements-lock.txt
```

## 🚀 Run it on Windows (VS Code, PowerShell)

These steps match the machine this was built for: project in `D:\Football.Spark.Analytics`, JDK 17 in `D:\Tools\Java\jdk-17.0.21.1+2`, Hadoop helpers in `D:\Tools\hadoop-3.4.1\bin`, Spark temp in `D:\spark-temp`. Different folders? Set `$env:FSA_JAVA_HOME` / `$env:FSA_HADOOP_HOME` before step 3.

**Prerequisites:** Python 3.13 (64-bit), Temurin JDK 17, `winutils.exe` + `hadoop.dll` (Hadoop 3.4.x) and Git. About 6 GB free disk for all four leagues (1.5 GB for the Premier League only).

```powershell
# 1. Get the code (first time only)
cd D:\Football.Spark.Analytics
git pull                                   # or: git clone https://github.com/nagham245/Football.Spark.Analytics.git
git checkout claude/project-thread-x2qooa     # the default branch; it has all merged work

# 2. Install the exact tested packages into the project venv (first time only)
.\.venv\Scripts\python.exe -m pip install -r requirements-lock.txt

# 3. Set up Spark for this terminal (every new terminal)
. .\scripts\setup_env.ps1

# 4. Run the unit tests (about 2 minutes)
.\.venv\Scripts\python.exe -m pytest -q

# 5. Run the whole pipeline: download -> bronze -> clean -> analytics -> xG model -> player roles
.\scripts\run_windows.ps1                          # Premier League only (~1.1 GB download)
.\scripts\run_windows.ps1 -Leagues PL,LL,SA,L1     # all four leagues (~4.3 GB download)

# 6. Open the dashboard (http://localhost:8501)
.\.venv\Scripts\python.exe -m streamlit run dashboard\app.py

# 7. Re-run the EDA notebook (optional; or open it in VS Code and "Run All")
.\.venv\Scripts\python.exe -m jupyter nbconvert --to notebook --execute --inplace notebooks\02_eda.ipynb
```

If PowerShell refuses to run scripts, allow them for this terminal only: `Set-ExecutionPolicy -Scope Process Bypass`.

Each stage can also run alone, e.g. `.\.venv\Scripts\python.exe src\clean.py --leagues PL LL SA L1`. Every script has `--help`. `run_windows.ps1 -SkipDownload` reuses data already in `data\raw`, and `-Quick` uses a one-point xG grid for a fast smoke run.

### Stage timings (4 cores, 16 GB RAM, all four leagues)

| Stage | Output | Time |
|---|---|---:|
| download | 3,038 JSON files, 4.3 GB | ≈1–10 min (network) |
| bronze | 5.3 M events → 590 MB Parquet | 84 s |
| clean | silver tables + quality report | 46 s |
| analytics | 11 gold tables | 30 s |
| xg_model | 3 models × 3-fold CV grid, 37.5 k shots | 283 s |
| player_roles | KMeans k=3..8 | ≈25 s |

### macOS / Linux

```bash
python3.13 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt          # needs Java 17 on PATH / JAVA_HOME
pytest -q
./run.sh PL LL SA L1                      # or: make run LEAGUES="PL LL SA L1"
streamlit run dashboard/app.py
```

<details>
<summary><b>Troubleshooting</b></summary>

| Symptom | Fix |
|---|---|
| `JAVA_HOME is not set` / `Java gateway process exited` | Dot-source `.\scripts\setup_env.ps1` in this terminal; check the JDK path it prints |
| `getSubject is not supported` | Java 22+ is being used; PySpark 4.0 needs Java 17 or 21 |
| `HADOOP_HOME and hadoop.home.dir are unset` or Parquet write fails | `winutils.exe` must be in `%HADOOP_HOME%\bin`; `setup_env.ps1` warns if it is missing |
| `Python worker failed to connect back` | `setup_env.ps1` sets `PYSPARK_PYTHON` to the venv Python; open a new terminal and dot-source it again |
| `OutOfMemoryError: Java heap space` | `$env:FSA_DRIVER_MEMORY = "6g"` before `setup_env.ps1` (16 GB RAM machine) |
| `No gold tables found` in the dashboard | Run the pipeline (step 5) first |
| pip or download `CERTIFICATE_VERIFY_FAILED` (antivirus HTTPS scanning) | `.\.venv\Scripts\python.exe scripts\make_ca_bundle.py`, then dot-source `setup_env.ps1` again |
| `run_windows.ps1` stops on a Java warning | It judges stages by exit code only; make sure you have the latest version |

</details>

## 🧠 How Spark is used (not just imported)

- **Reading:** `spark.read.json(multiLine=True)` over all 3,038 files with stored schemas (no inference pass), `input_file_name()` + regex for the match id, broadcast join to the match keys.
- **Storage:** Parquet partitioned by `competition_id/season_id`, dynamic partition overwrite; raw JSON untouched.
- **Cleaning at scale:** column expressions and higher-order functions on nested arrays (shot freeze frames: opponents in the shooting cone via a point-in-triangle lambda, goalkeeper position via `filter` + `try_element_at`).
- **Analytics:** Spark SQL on temp views (`RANK() OVER`, cumulative and 5-match rolling windows), multi-table joins and window-based shares (possession); `DataFrame.stat.corr` in the notebook; the physical plan proving a `BroadcastHashJoin` is saved in `reports/spark_plans/`.
- **Machine learning:** MLlib `Pipeline` (StringIndexer → OneHotEncoder → Imputer → VectorAssembler → [StandardScaler] → classifier), `CrossValidator` with `foldCol` so no match is split across folds; `ClusteringEvaluator` for KMeans.
- **Driver safety:** only aggregated gold tables (hundreds to thousands of rows) are ever converted to pandas.

## 📈 Results (from our own run)

All numbers come from the generated reports; see [`report/REPORT.md`](report/REPORT.md) for the full write-up.

- **Data quality** (per league in `reports/data_quality_PL_LL_SA_L1.md`):

  | Check | Premier League | La Liga | Serie A | Ligue 1 |
  |---|---:|---:|---:|---:|
  | Events | 1,313,773 | 1,295,354 | 1,353,739 | 1,358,593 |
  | Duplicate event ids / match ids / lineups | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 |
  | R2 locations clipped to the pitch | 3 | 9 | 1 | 2 |
  | R3 negative durations nulled | 2 | 2 | 0 | 1 |
  | R5 passes with unknown outcome | 1,961 | 2,465 | 2,699 | 2,495 |
  | R7 system events (no player) | 4,737 | 4,853 | 5,309 | 5,494 |
  | R8 shots without freeze frame (all penalties) | 73 | 81 | 117 | 83 |
  | R10 event rows with team name standardised | 0 | 0 | 0 | 33,947 |
  | **R9 score mismatches** | **0** | **0** | **0** | **0** |
  | Events without location (non-spatial) | 8,077 | 9,182 | 10,078 | 10,123 |
  | Matches without referee / stadium | 0 / 0 | 19 / 0 | 0 / 0 | 30 / 5 |

  After cleaning, event-stream goals match every final score (**0 mismatches** in 1,517 matches). League tables match the official 2015/16 tables (Leicester 81, Barcelona 91, Juventus 91; PSG 93 from 37 published matches).
- **Home advantage** in all four leagues: home teams win 41.3% (Premier League) to 48.2% (La Liga) of matches against 27.6–30.5% for away teams, and also create more xG (La Liga 1.47 vs 1.11 per match).
- **What wins points:** across all 80 team-seasons, points correlate more with xG difference (r = 0.89) than with possession (r = 0.64).
- **Shot quality:** conversion falls from 42% at 3–6 yards to 3.5% at 39–42 yards; with no opponent between shooter and goal 44% of shots go in, with three or more only 4.5%.
- **xG model** (37,488 non-penalty shots; test = 7,508 shots from 302 held-out matches):

  | Model | ROC-AUC | Log loss | Brier |
  |---|---:|---:|---:|
  | Logistic regression (best by log loss) | 0.800 | 0.2564 | 0.0726 |
  | Gradient-boosted trees | 0.801 | 0.2571 | 0.0725 |
  | Random forest | 0.790 | 0.2658 | 0.0747 |
  | Constant baseline | 0.500 | 0.3169 | 0.0870 |
  | StatsBomb xG (benchmark, not a feature) | 0.811 | 0.2503 | 0.0706 |

  More data helps: trained on the Premier League alone the best model reached AUC 0.782 / log loss 0.281.
- **Player roles:** KMeans on 1,251 outfield players (900+ minutes) picks k = 3 by silhouette (0.407): defenders (clearances, interceptions), ball-winning/carrying midfielders and full-backs, and finishers (xG, shots, dribbles). On the Premier League alone k = 4 also separates the creators.

## 📊 Dashboard

A football-broadcast style Streamlit app (deep navy, pitch green, lime accents; scoreboard header, player cards). It reads only the gold tables and reports, never starts Spark and needs no internet connection. Every page credits StatsBomb and states that the data is the historical 2015/16 season.

| Page | What you can do |
|---|---|
| 🏟️ **Overview** | Project identity, 7 KPIs, a card per league (champion, top scorer, style), league comparison, goal timing, home advantage, headline findings |
| 🏆 **Leagues & Teams** | Pick a league: table with xG/xGA/xGD, goals vs xG, xG difference vs points, head-to-head team comparison, season progression, pass network |
| 🔎 **Scouting Center** | Search and filter players, top-player cards, top-15 ranking, percentile scouting profiles with side-by-side comparison, KMeans roles (scatter + cluster centres), shot maps |
| ⚽ **Match Center** | Pick any match: scoreboard, mirrored team stats, shot map, cumulative xG race, shot list |
| 🎯 **xG Analytics** | What xG is, how our model was built, model comparison vs baseline and StatsBomb, calibration, coefficients, our xG vs StatsBomb's |
| 🧪 **Data Quality** | Must-be-zero checks per league, every cleaning rule per league, normalised league comparison, missing-value heatmap |
| 💡 **Findings** | Findings computed from the gold tables for the leagues in view, with the charts behind them |

The sidebar league filter applies everywhere. Leagues carry their country flag; clubs carry a round badge with their three-letter code in club colours. Real crests are not bundled (they are club trademarks), but any you add to `dashboard/assets/crests/` are used automatically, read from disk with no web requests (see the README in that folder). Screenshots: `report/figures/dashboard_*.png`.

![Overview](report/figures/dashboard_overview.png)

## 🧪 Tests

`python -m pytest -q` runs unit tests for every stage on tiny synthetic data (no download needed), plus page-render tests for the dashboard when gold tables exist. CI (GitHub Actions, Python 3.13 + Java 17) runs them on every push.

## 👥 Team

| Member | Responsibility (details in [`docs/TEAM_TASK_DISTRIBUTION.md`](docs/TEAM_TASK_DISTRIBUTION.md)) |
|---|---|
| _Member 1_ | Dataset, collection and preprocessing |
| _Member 2_ | Spark architecture and processing pipeline |
| _Member 3_ | EDA and football analytics |
| _Member 4_ | Machine learning and model evaluation |
| _Member 5_ | Dashboard, integration, testing and presentation |

## 🙏 Credits

- **Data:** © [StatsBomb](https://statsbomb.com/), free under the [StatsBomb Open Data terms](https://github.com/statsbomb/open-data). Details in [`data/README.md`](data/README.md).
- **Code base:** builds on **[soccer-spark-analysis](https://github.com/Senaye2003/soccer-spark-analysis)** by Senaye2003 (© 2025 ITCS6190-Fall2025, MIT License), via the team copy aaaah969/football-spark-analytics. The original modules are kept in `src/` as a baseline, the original README is in [`docs/ORIGINAL_README.md`](docs/ORIGINAL_README.md), and every change is listed in [**WHAT_WE_CHANGED.md**](WHAT_WE_CHANGED.md).

## 📄 License

[MIT](LICENSE). The original copyright notice is retained as the license requires.
