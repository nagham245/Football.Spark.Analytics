# Final demo guide

A live demo of about 10 minutes, set up and run on the team's Windows PC.

> **Test status.** Every command and every dashboard step below was run in a Linux cloud container on
> 12 Dec 2026, with the full four-league data. All 7 pages loaded with 0 exceptions and 0 browser console
> errors, and the 118 automated tests passed. The Windows commands are the ones the team used for its earlier
> Windows run, but this exact sequence **has not been run on Windows yet**. Do one full rehearsal on the demo
> PC before the defense (§4).

## 1. What the demo PC needs

| Component | Version | Notes |
|---|---|---|
| Windows | 10 or 11, 64-bit | 16 GB RAM recommended (8 GB works for one league) |
| Python | **3.13**, 64-bit | the project venv is `.venv` in the repo folder |
| Java | **JDK 17** (Temurin) | PySpark 4.0 needs Java 17 or 21; it fails on 8, 11 and 22+ |
| Hadoop helpers | `winutils.exe` + `hadoop.dll` for **Hadoop 3.4.x** in `<HADOOP_HOME>\bin` | needed for Spark to write Parquet on Windows |
| Spark | **PySpark 4.0.5** from pip | no separate Spark install; it is in `requirements-lock.txt` |
| Disk | about 6 GB free | 4.3 GB raw JSON + about 1 GB Parquet |
| Git | any recent | |

Paths used on the team PC (change them with the variables below if yours differ):

| Variable | Default in `scripts/setup_env.ps1` | Purpose |
|---|---|---|
| `FSA_JAVA_HOME` → `JAVA_HOME` | `D:\Tools\Java\jdk-17.0.21.1+2` | JDK 17 folder |
| `FSA_HADOOP_HOME` → `HADOOP_HOME` | `D:\Tools\hadoop-3.4.1` | folder with `bin\winutils.exe` |
| `SPARK_LOCAL_DIRS` | `D:\spark-temp` | Spark scratch space |
| `FSA_DRIVER_MEMORY` | `4g` | Spark driver memory |
| `FSA_SHUFFLE_PARTITIONS` | `8` | shuffle partitions |
| `PYSPARK_PYTHON`, `PYSPARK_DRIVER_PYTHON` | the venv's `python.exe` | set automatically |
| `FSA_DATA_DIR`, `FSA_REPORTS_DIR` | repo `data\` and `reports\` | optional overrides (`src/config.py`) |

## 2. One-time setup

```powershell
cd D:\Football.Spark.Analytics
git pull
git checkout claude/project-thread-x2qooa          # default branch with all work
py -3.13 -m venv .venv                              # only if .venv does not exist
.\.venv\Scripts\python.exe -m pip install -r requirements-lock.txt
```

## 3. Before every demo (in each new PowerShell window)

```powershell
cd D:\Football.Spark.Analytics
. .\scripts\setup_env.ps1                           # note the dot and space: it sets JAVA_HOME etc. for this window
```

Expected: it prints `JAVA_HOME`, `HADOOP_HOME`, `PYSPARK_PYTHON`, `SPARK_LOCAL_DIRS` and the driver memory,
with no warning lines.

**If the data is not there yet** (no `data\processed\gold`), build it once. Allow about 8 minutes plus the
download:

```powershell
.\scripts\run_windows.ps1 -Leagues PL,LL,SA,L1      # add -SkipDownload if data\raw is already filled
```

Expected: six stages, each ending in `done in N s` (bronze about 84 s, clean 46 s, analytics 30 s,
xG model about 5 min, player roles 25 s), then `Pipeline finished`.

**Start the dashboard:**

```powershell
.\.venv\Scripts\python.exe -m streamlit run dashboard\app.py
```

Expected: `Local URL: http://localhost:8501`. Open it in the browser. The first page load reads the gold tables
(a few seconds); after that, pages switch instantly because of `st.cache_data`.

## 4. Rehearsal checklist (day before)

- [ ] `.\.venv\Scripts\python.exe -m pytest -q`: expect `118 passed, 1 skipped` (the skip turns into a pass
      once all 80 crests are in the repo). Takes about 2 minutes.
- [ ] Dashboard opens at http://localhost:8501 and every step of §5 works.
- [ ] Browser zoom at 100% (or 90% on a small projector); full screen with F11.
- [ ] Screenshots in `report/figures/` and the slides are open in a second window (backup, §7).
- [ ] Laptop on mains power, notifications off, sleep disabled.

## 5. Demo sequence (about 10 minutes)

Keep one person driving the mouse and one speaking. Each step says what to click, what to say and what
should appear.

### Step 1: Overview (1.5 min)
**Click:** 🏟️ Overview (opens by default).
**Say:** "This is Football Spark Analytics. We processed the complete 2015/16 season of four leagues from
StatsBomb Open Data: 3,038 JSON files and 4.3 GB, with Apache Spark. Everything you see comes from the gold
tables our Spark pipeline wrote."
**Expect:** the KPI row shows 1,517 matches, 3,997 goals and 2.63 goals per match. Below it are four league
cards with flag, champion and top scorer, the league comparison bars, goal timing, home advantage and key findings.
**Interaction:** in the sidebar, remove *La Liga* from "Leagues in view". The KPIs drop to 1,137 matches
and the cards and charts update. Add it back.
**Highlight:** home teams win 41–48% of matches in every league; the most goals come in minutes 75–90+.

### Step 2: Leagues & Teams (2 min)
**Click:** 🏆 Leagues & Teams → league *Premier League*.
**Say:** "The table was built with Spark SQL: `RANK()` over a window per competition, from a union of the home
and away rows. Leicester won with 81 points, but look at the xG columns."
**Expect:** the table with crest (or initials badge), points, xG, xGA and xGD. "Goals vs xG" and "xG
difference vs points" charts appear, the second with r ≈ 0.90 for the Premier League.
**Interaction:** Head to head: *Leicester City* vs *Arsenal*. Season progression: pick Leicester City,
Tottenham Hotspur and Arsenal with the metric *League position*. Pass network: *Leicester City*.
**Highlight:** "Across all 80 teams, points follow xG difference (r = 0.89) much more closely than possession
(r = 0.64)."

### Step 3: Match Center (1 min)
**Click:** ⚽ Match Center → league *Premier League*, team *Leicester City*, any match.
**Say:** "Any of the 1,517 matches: scoreboard, team stats, both teams' shots on one pitch, and the xG race, i.e.
how chance quality built up during the match."
**Expect:** scoreboard with crests, a stats comparison, a shot map (★ = goal) and the xG race line chart.

### Step 4: Scouting Center (1.5 min)
**Click:** 🔎 Scouting Center.
**Say:** "Per-90 statistics for every player, built by joining events with minutes played from the lineups.
KMeans in Spark MLlib groups 1,251 outfield players into roles."
**Interaction:** rank by *NP goals − npxG* (finishing above expectation). Open the scouting profile for a player, and
compare two players. Scroll to Player roles (scatter and cluster-centre heatmap). Shot map: *Harry Kane*.
**Highlight:** k = 3 was chosen by silhouette (0.407). The clusters read as defenders, midfield ball-winners
and attackers, and the labels come from the centroid values, not from us.

### Step 5: xG Analytics (1.5 min)
**Click:** 🎯 xG Analytics → model run *Four leagues (PL, LL, SA, L1)*.
**Say:** "Expected goals is the probability that a shot is scored. We trained three Spark MLlib models on 37,488
non-penalty shots and tested them on 302 matches the models never saw. Our logistic regression reaches ROC-AUC
0.800 and log loss 0.256. StatsBomb's commercial model gets 0.811 on the same shots."
**Expect:** KPIs: best model, ROC-AUC 0.800, log loss 0.256, Brier 0.0726, 7,508 test shots and
**0 leaked matches**. Below are the model comparison, calibration curve, feature effects, and our xG vs StatsBomb.
**Highlight:** "Leaked matches = 0: we split by match, so no match is in both training and test. StatsBomb's xG is
never a feature, only a benchmark. Distance and angle are the strongest features."

### Step 6: Data Quality (1 min)
**Click:** 🧪 Data Quality.
**Say:** "Cleaning is measured, not assumed. Every rule is counted per league from the report our pipeline
writes."
**Expect:** 5,321,459 events and 1,517 matches; Duplicates 0; Mismatches 0; Names fixed 33,947 (Ligue 1). The
validation grid is all zero and green; then come the cleaning rules per 100,000 events and the missing-values heatmap.
**Highlight:** R9: the goals counted from events equal every final score. R10: Ligue 1 teams had several names
for one id, and we fixed it by id.

### Step 7: Findings (1 min)
**Click:** 💡 Findings.
**Say:** "These statements are computed live from the gold tables, so they change with the filter."
**Interaction:** select only *Ligue 1* in the sidebar; the statements and evidence charts recompute.
Then select all four leagues again.

### Step 8: Close (30 s)
**Say:** "Raw JSON to dashboard in one reproducible Spark pipeline: bronze, silver, gold, two MLlib models, 118
automated tests. Thank you, we're happy to take questions."

### Optional: Spark live (if the examiners ask to see Spark run)
In a second PowerShell window (after `setup_env.ps1`):
```powershell
.\.venv\Scripts\python.exe src\analytics.py --leagues PL LL SA L1    # about 30 s, rewrites the gold tables
```
Then open `reports/spark_plans/shots_x_matches_join.txt` and point to `BroadcastHashJoin` and
`PartitionFilters`, and open `reports/benchmarks.md`: Parquet is 7× faster than raw JSON (0.43 s vs 3.16 s).
The results are the same as before. The dashboard caches the tables, so restart it (Ctrl+C in its window, then
the same `streamlit run` command) if you want it to read the rewritten files.

## 6. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| Dashboard shows "Setup needed" | no gold tables | run `.\scripts\run_windows.ps1 -Leagues PL,LL,SA,L1 -SkipDownload` |
| `streamlit` is not recognised | venv not used | always call `.\.venv\Scripts\python.exe -m streamlit ...` |
| Port 8501 in use | an earlier dashboard is still running | close that window, or add `--server.port 8502` and open http://localhost:8502 |
| `JAVA_HOME is not set` / `java not found` | `setup_env.ps1` not dot-sourced in this window | `. .\scripts\setup_env.ps1` (dot, space) |
| `UnsupportedOperationException: getSubject` | Java 22+ | point `FSA_JAVA_HOME` to JDK 17 |
| `HADOOP_HOME and hadoop.home.dir are unset` or `NativeIO` error on write | missing `winutils.exe` / `hadoop.dll` | put both in `<HADOOP_HOME>\bin`; check the path printed by `setup_env.ps1` |
| `Python worker failed to connect back` | Spark started a different Python | re-run `setup_env.ps1` (sets `PYSPARK_PYTHON` to the venv) |
| Out of memory in `xg_model.py` | 4 GB driver too small on this PC | `$env:FSA_DRIVER_MEMORY="6g"` before `setup_env.ps1`, or run `run_windows.ps1 ... -Quick` |
| Script blocked: "running scripts is disabled" | PowerShell execution policy | `Set-ExecutionPolicy -Scope Process Bypass` in that window |
| Crests show as coloured initials | crest files not in `dashboard\assets\crests` | expected unless the crests were fetched; the dashboard works either way |
| Page looks cramped on the projector | resolution | browser zoom 90%, collapse the sidebar with `<` |

## 7. Backup plans

**If the internet fails:** nothing changes. The dashboard makes no web requests (no CDN fonts or remote
images; crests and flags are local). The pipeline needs internet only for the first download. Have the data
built the day before.

**If the dashboard fails to start:**
1. Read the error in the PowerShell window; most causes are in §6.
2. Run `.\.venv\Scripts\python.exe -m pytest -q tests\test_dashboard_app.py` to see which page fails.
3. Fall back to the screenshots: `report/figures/dashboard_overview.png`, `dashboard_teams.png`,
   `dashboard_players.png`, `dashboard_match.png`, `dashboard_model.png`, `dashboard_quality.png`,
   `dashboard_findings.png`. Walk through them with the same script.

**If Spark fails during a live run:** do not debug live. The dashboard reads the gold tables already on disk,
so it keeps working. Show the evidence of earlier runs: `reports/data_quality_PL_LL_SA_L1.md`,
`reports/model/xg_metrics_PL_LL_SA_L1.md`, `reports/spark_plans/shots_x_matches_join.txt`,
`reports/benchmarks.md`, and the stage timings in `README.md`.

**If the demo PC fails completely:** a second laptop with the repo cloned and the data already built.
Otherwise use the slides (`presentation/Football_Spark_Analytics_Final.pptx`), which contain screenshots of
every page.
