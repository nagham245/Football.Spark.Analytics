# Demo script (about 8 minutes)

Slides: `presentation/Football_Spark_Analytics.pptx` (13 slides, speaker notes included).
The older `docs/slides/presentation.pptx` belongs to the original project and is kept for credit only.

## Before the demo
1. Open PowerShell in `D:\Football.Spark.Analytics` and run `. .\scripts\setup_env.ps1`.
2. Make sure the pipeline has run once for all four leagues (`.\scripts\run_windows.ps1 -Leagues PL,LL,SA,L1`, about 8 minutes plus download).
3. Start the dashboard: `.\.venv\Scripts\python.exe -m streamlit run dashboard\app.py` and open http://localhost:8501.
4. Optional: open `notebooks/02_eda.ipynb` and `reports/data_quality_PL_LL_SA_L1.md` in VS Code.

## 1. Spark at work (1.5 min)
- In a second terminal run one stage live, e.g. `.\.venv\Scripts\python.exe src\analytics.py --leagues PL LL SA L1` (about 30 s).
- Show `reports/spark_plans/shots_x_matches_join.txt`: point to `BroadcastHashJoin` and the partition filter.
- Show `reports/benchmarks.md`: Parquet 7× faster than JSON; broadcast vs sort-merge; cache.

## 2. Data quality (1 min)
- Dashboard → **🧪 Data Quality**: the must-be-zero grid is green for every league. Explain R9 (goals must equal the score) and R10 (Ligue 1 team names fixed by id: 33,947 rows, 0 mismatches after). Show the missing-value heatmap.

## 3. Overview and home advantage (1 min)
- Dashboard → **🏟️ Overview**: KPIs for 1,517 matches, the four league cards, the home-advantage chart (home wins 41–48%).
- Remove La Liga in the sidebar filter to show the KPIs update.

## 4. Teams (1.5 min)
- **🏆 Leagues & Teams** → Premier League: table with xG columns (Leicester 81), goals vs xG, xG difference vs points. Team comparison Leicester City vs Arsenal.
- Season progression: pick Leicester, Tottenham, Arsenal; metric "League position".
- Pass network for Leicester City.

## 5. A match (1 min)
- **⚽ Match Center** → team "Leicester City" → pick any match; read the scoreboard, team stats, shot map and xG race.

## 6. Players and roles (1 min)
- **🔎 Scouting Center**: rank by "NP goals − npxG" (finishing above xG); open a scouting profile and compare two players; KMeans role scatter and cluster centres; shot map for Harry Kane.

## 7. The xG model (1 min)
- **🎯 xG Analytics** → four-league run: AUC 0.800 vs StatsBomb 0.811 on 302 unseen matches; calibration curve near the diagonal; distance and angle dominate.
- Stress: split by match and StatsBomb xG never used as a feature.

## 8. Findings (30 s)
- **💡 Findings**: statements generated from the data; change the league filter to show they recompute.

Full question bank: `docs/DEFENSE_GUIDE.md`.

## Likely questions
- *Why not pandas?* 4.3 GB of nested JSON; Spark reads the files in parallel and never collects raw data to the driver (benchmarks, plan).
- *Is the model leaking?* No: post-shot fields and provider xG are excluded; match-based split and folds (`tests/test_xg_model.py`).
- *Why logistic regression as best?* Lowest test log loss; GBT is tied on AUC; simpler to explain.
- *What is missing?* Three Ligue 1 matches are not in the open data; one season only; event data only.
