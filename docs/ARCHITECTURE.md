# Technical documentation: architecture, pipeline and data flow

This page explains how Football Spark Analytics works end to end, stage by stage, with the file and
function that implements each step. Numbers are from the four-league reference run
(`reports/data_quality_PL_LL_SA_L1.md`, `reports/model/*.md`).

## 1. The big picture

```mermaid
flowchart LR
    A[StatsBomb Open Data<br/>3,038 JSON files · 4.3 GB] -->|scripts/download_statsbomb.py| R[(data/raw<br/>never modified)]
    R -->|src/bronze.py| B[(bronze Parquet<br/>5.3 M events)]
    B -->|src/clean.py · rules R1–R10| S[(silver<br/>events · shots · passes<br/>matches · player_minutes)]
    S -->|src/analytics.py · Spark SQL| G[(gold<br/>11 small tables)]
    S -->|src/xg_model.py · MLlib| G
    G -->|src/player_roles.py · MLlib KMeans| G
    B -.->|quality report| Q[reports/data_quality_*.md/json<br/>reports/missing_values_*.json]
    G --> D[dashboard/app.py<br/>Streamlit]
    Q --> D
    S --> N[notebooks/02_eda.ipynb]
```

| Layer | Folder | What it holds | Size (4 leagues) |
|---|---|---|---|
| raw | `data/raw/{matches,events,lineups}` | JSON exactly as downloaded; never edited | 4.3 GB |
| bronze | `data/processed/bronze` | Lossless Parquet copy with league keys, partitioned `competition_id/season_id` | ≈590 MB |
| silver | `data/processed/silver` | Flat, cleaned, analysis-ready tables | few hundred MB |
| gold | `data/processed/gold` | Aggregates the dashboard and notebook read | ≈5 MB |
| reports | `reports/` | Data quality, model metrics, Spark plans, benchmarks, figures (committed) | small |

`data/` is git-ignored; `reports/` is committed so results can be checked without re-running.

Why this layout (medallion / Bronze-Silver-Gold): each stage reads the previous layer from disk, so a stage
can be re-run alone (`--leagues PL LL SA L1`), bugs can be fixed downstream without re-downloading, and
the expensive JSON parse happens once.

## 2. Stage by stage

### 2.0 Download — `scripts/download_statsbomb.py`
Standard library only. 8 threads; each file is validated as JSON and written to a `.part` file, then
renamed, so an interrupted run never leaves a broken file; re-runs skip finished files. 1 matches file per
league + 1 events + 1 lineups file per match (1,517 × 2 + 4 = 3,038 files).

### 2.1 Bronze — `src/bronze.py`
| Step | Code | Spark feature |
|---|---|---|
| Read the 4 matches files, add the league name | `read_matches` | `spark.read.json(multiLine)`, `create_map` |
| Read all event / lineup files with the **stored schema** | `read_per_match` | `spark.read.schema(load_schema(...)).json(files)`: no inference pass, stable types |
| Match id from the file name | `match_id_from_path` | `input_file_name()` + `regexp_extract` |
| Attach competition/season/league | `read_per_match` | **broadcast join** to the 1,517-row match-key table |
| Schema drift check | `schema_drift` | infers a sample and lists fields missing from the stored schema |
| Write | `write` | Parquet, `partitionBy("competition_id","season_id")`, dynamic partition overwrite |

Lazy evaluation: everything before `write.parquet` is only a plan; the JSON is parsed once, at the write.

### 2.2 Silver and data quality — `src/clean.py`
| Rule | What | Decision |
|---|---|---|
| R1 | duplicate event id | keep first (window `row_number`, only run if duplicates exist) |
| R2 | location outside 120×80 | clip to the pitch, flag; **missing locations stay null** |
| R3 | negative duration | set null, flag |
| R4 | pass outcome null | = "Complete" (StatsBomb convention) |
| R5 | pass outcome "Unknown" | kept, excluded from completion % |
| R6 | under_pressure / counterpress null | = false |
| R7 | events without a player | kept, excluded from player stats |
| R8 | shots without freeze frame | features null (all are penalties) |
| R9 | goals in events vs final score | must be 0 mismatches (validation) |
| R10 | one team id, several names | one canonical name per team id, from the matches file |

Also built here: the **shots** table with geometry (distance, angle) and freeze-frame features using
higher-order functions on the nested array (`filter`, `transform`, `try_element_at`, a point-in-triangle
SQL lambda for "opponents in the shooting cone"); **passes** (completion, progressive, crosses, assists);
**matches** (result); **player_minutes** from lineup position spells (window to pick the main position).

The quality report (`quality_report`, `missing_values`, `write_report`) counts every rule **per league in
one Spark aggregation per table** (`_by_league`: conditional sums grouped by league), adds duplicate checks
for match ids and lineups, and writes null counts per key column. Output:
`reports/data_quality_<tag>.{md,json}` and `reports/missing_values_<tag>.json`.

### 2.3 Gold — `src/analytics.py`
| Gold table | Function | Spark technique |
|---|---|---|
| `league_table` | `league_table` | Spark SQL on a temp view; `RANK() OVER (PARTITION BY competition_id ORDER BY points, GD, GF)` |
| `team_match_stats` | `team_match_stats` | union of home/away views; joins of match rows with shot, pass and event aggregates; possession as a window share |
| `team_form` | `team_form` | window frames: cumulative points, 5-match rolling points and xG difference, position after each match |
| `team_season` | `team_season` | aggregation + join with the table |
| `home_away`, `league_comparison` | same names | Spark SQL with conditional aggregation |
| `player_season` | `player_season` | join of events/shots/passes with player minutes; per-90 rates |
| `goal_timing`, `shot_zones` | same names | bucketing with `when`, grouping |
| `shots_map` | `shots_map` | broadcast join shots × matches (plan saved to `reports/spark_plans/`) |
| `pass_network` | `pass_network` | grouping by passer and recipient; average positions |

`write_gold` repartitions by `competition_id` and writes partitioned Parquet. The events DataFrame and team
stats are `cache()`d because several gold tables reuse them.

### 2.4 xG model — `src/xg_model.py` (Spark MLlib)
1. **Data:** silver shots, penalties removed (37,488 non-penalty shots). Label = goal (1) / no goal (0).
2. **Split by match:** `abs(xxhash64(match_id)) % 5 == 0` → test (≈20% of matches). No match is in both sets
   (`matches_in_both = 0` in the report). Folds for cross-validation also come from the match hash and are
   passed as `foldCol`, so tuning never sees one match on both sides.
3. **Features** (known at the moment of the shot): distance, angle, opponents in cone, opponents within 5 yd,
   goalkeeper distance to goal, first time, under pressure, one-on-one, open goal, body part group,
   technique, shot type, play pattern. **Excluded:** StatsBomb xG (provider's prediction → leakage; used only
   as a benchmark), outcome / end location (after the shot).
4. **Pipeline:** `StringIndexer → OneHotEncoder → Imputer(median, fit on train) → VectorAssembler →
   [StandardScaler] → classifier`.
5. **Models:** Logistic Regression, Random Forest, Gradient-Boosted Trees, each tuned with
   `CrossValidator` (3 match folds, AUC).
6. **Evaluation on held-out matches:** ROC-AUC, PR-AUC, log loss, Brier, 10-bin calibration; compared with a
   constant base rate and with StatsBomb xG. Best model chosen by **log loss** (xG is used as a probability).
7. **Outputs:** `reports/model/xg_metrics_<tag>.{json,md}`, gold `xg_calibration_<tag>`,
   `xg_test_predictions_<tag>`, saved pipeline in `data/processed/models`.

### 2.5 Player roles — `src/player_roles.py` (Spark MLlib)
Outfield players with 900+ minutes (1,251), 11 per-90 features, `StandardScaler`, `KMeans` for k = 3…8,
k chosen by silhouette (`ClusteringEvaluator`; best k = 3, 0.407). Each cluster is labelled by its three
most above-average standardised centroid features, so labels come from the data. Outputs
`reports/model/player_roles_<tag>.{json,md}` and gold `player_roles_<tag>`.

## 3. How the dashboard reads the data

```
dashboard/app.py      pages, layout, charts (Plotly)          ← only reads files
dashboard/gold_data.py loaders + data-driven findings          ← pandas.read_parquet / json
dashboard/theme.py    colours, CSS, Plotly template, cards     ← presentation only
dashboard/pitch.py    StatsBomb 120×80 pitch drawing
```

* `gold_data.read_gold(name)` reads a partitioned gold folder with `pandas.read_parquet` (pyarrow) and
  restores `competition_id` as an int. Results are cached with `st.cache_data`, so switching pages or
  filters does not re-read files.
* Reports are JSON written by the pipeline: `model_reports()`, `quality_reports()`, `missing_reports()`,
  `role_reports()`.
* The dashboard never starts Spark and never calls a web service; it runs offline once the pipeline has
  run. If gold tables are missing it shows a setup message instead of failing.
* Findings (`gold_data.insights`, `gold_data.key_findings`) are computed from the loaded tables each time a
  page renders, for the leagues selected in the sidebar; nothing is hard-coded.

| Page | Reads |
|---|---|
| Overview | `league_comparison`, `league_table`, `player_season`, `home_away`, `goal_timing`, `team_season`, `shot_zones` |
| Leagues & Teams | `league_table`, `team_season`, `team_form`, `pass_network` |
| Scouting Center | `player_season`, `player_roles_<tag>`, `reports/model/player_roles_<tag>.json`, `shots_map` |
| Match Center | `team_match_stats`, `shots_map` |
| xG Analytics | `reports/model/xg_metrics_<tag>.json`, `xg_calibration_<tag>`, `xg_test_predictions_<tag>` |
| Data Quality | `reports/data_quality_<tag>.json`, `reports/missing_values_<tag>.json` |
| Findings | `team_season`, `home_away`, `goal_timing`, `shot_zones`, `player_season`, `league_comparison`, xG reports |

## 4. Reproducibility

* Same code on Windows and Linux: all paths come from `src/config.py` (relative to the repo, overridable with
  `FSA_DATA_DIR` / `FSA_REPORTS_DIR`).
* Pinned packages: `requirements-lock.txt` (Windows, Python 3.13); direct dependencies in `requirements.txt`.
* Fixed seeds (42) for splits, CV and KMeans.
* Evidence: on 12 Dec 2026 the whole pipeline was re-run from a fresh download in a Linux cloud container.
  Every data-quality total, every gold table used by the report, the logistic-regression metrics (to 4
  decimals) and the KMeans clusters matched the Windows run; random forest and GBT metrics differed only in
  the 3rd–4th decimal (tree training depends on how Spark partitions the data). The EDA notebook re-executed
  without errors and produced identical text outputs.
