# Generated reports

Everything in this folder is written by the pipeline; nothing is typed by hand. The committed copies come from
our reference run (Linux, 4 cores, 16 GB RAM, PySpark 4.0.5, Java 17) on the four 2015/16 leagues
(`*_PL_LL_SA_L1`) and on the Premier League alone (`*_PL`). Running the pipeline again overwrites them.

| File | Written by |
|---|---|
| `data_quality_<leagues>.md/.json` | `src/clean.py` (cleaning rules R1–R10 and checks) |
| `model/xg_metrics_<leagues>.md/.json` | `src/xg_model.py` (metrics, calibration, feature importance) |
| `model/player_roles_<leagues>.md/.json` | `src/player_roles.py` (silhouette by k, clusters) |
| `figures/*.png` | `notebooks/02_eda.ipynb` |
| `spark_plans/shots_x_matches_join.txt` | `src/analytics.py` (physical plan showing the broadcast join) |
