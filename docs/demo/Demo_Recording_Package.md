# Football Spark Analytics: demo video and recording package

## 1. What is in this package

| File | What it is |
|---|---|
| `Football_Spark_Demo.mp4` | A real screen recording of the running dashboard (10 min 40 s), 1600×900. Every page, filter change and scroll in it really happened in the browser. |
| `Football_Spark_Demo.srt` | The same captions as a subtitle file, if you want to turn them on or off in a player, or reuse them over your own recording. |
| `Demo_Recording_Package.md` | This file: how to record your own version on Windows, the narration script with timings, and a checklist. |

**Be clear about how it was made, if anyone asks.** The video was recorded automatically with Playwright (headless Chromium) on a Linux machine, against the real Streamlit app and the real gold data from this project. It was **not** recorded on Windows. It has **no voice**: the explanation is shown as synchronized on-screen captions, and the green ring shows where the click happens. Club badges appear as initials because the crest images are not part of the repository yet.

For the final defense, the best version is one you record yourselves on the team laptop with a voice-over, using the script below. The automated video is a safe backup.

## 2. How to record it yourselves on Windows

**Before you start**
1. Open PowerShell in `D:\Football.Spark.Analytics` and set the variables from the README (JAVA_HOME, HADOOP_HOME, PYSPARK_PYTHON).
2. Start the dashboard: `.\.venv\Scripts\python.exe -m streamlit run dashboard/app.py`. Wait for `Local URL: http://localhost:8501`.
3. Open http://localhost:8501 in Chrome or Edge, visit every page once (this warms the cache so pages load fast in the recording), then go back to **Overview**.
4. Set the browser zoom to 90% and press F11 for full screen. Close notifications (Windows Focus assist: on).

**Option A: Xbox Game Bar (built into Windows 10/11, no install)**
1. Click the browser window, then press **Win + Alt + R** to start recording. A small timer appears.
2. Turn the microphone on in the capture widget (**Win + G**, then the microphone icon), or press **Win + Alt + M**.
3. Follow the narration script. Press **Win + Alt + R** again to stop.
4. The file is saved in `C:\Users\<you>\Videos\Captures`.
Note: Game Bar records one window only, so record from the browser window, not the desktop.

**Option B: OBS Studio (free, more control)**
1. Install OBS from obsproject.com. Sources: add **Window Capture** (the browser) and **Audio Input Capture** (your microphone).
2. Settings → Output: Recording format **mp4**, Video: 1920×1080, 30 fps.
3. Press **Start Recording**, follow the script, then **Stop Recording**. File goes to your Videos folder.

**Tips:** speak slowly, pause for 1–2 seconds after each click so the page finishes loading, and keep the mouse still while you talk about a chart. Aim for 9–11 minutes. If a page shows a spinner, wait; do not click again.

## 3. Narration script, synchronized with the video

The times match `Football_Spark_Demo.mp4`. When you record your own version, follow the same order; your timings will differ slightly.

### Intro

| Time | Say this (narration) |
|---|---|
| 0:00 | This demo walks through the Football Spark Analytics dashboard: 7 pages built on gold tables produced by a PySpark pipeline. |
| 0:09 | The pipeline: raw StatsBomb JSON → bronze Parquet → silver (cleaned, rules R1–R10) → gold analytics tables, all in Spark (local[*]). |
| 0:19 | Spark MLlib trains an expected-goals (xG) model and a KMeans player-role clustering. The dashboard only reads the gold Parquet with pandas. |
| 0:29 | The dashboard is started with streamlit run dashboard/app.py and opens at http://localhost:8501. |

### 1/7 · Overview

| Time | Say this (narration) |
|---|---|
| 0:44 | Overview: headline KPIs for everything in view: matches, goals, goals per match, shots, conversion and pass completion. |
| 0:54 | The sidebar holds navigation for the 7 pages and a global league filter that every page respects. |
| 1:05 | Per-league cards and the league comparison: La Liga scores most (2.74 goals per match), Ligue 1 least (2.52). |
| 1:18 | Further down: the season summary charts, all computed by Spark in the gold layer. |
| 1:28 | Interaction: remove Ligue 1 from the league filter and the KPIs recompute instantly. |
| 1:36 | Now the numbers cover only Premier League, La Liga and Serie A. |
| 1:50 | Ligue 1 is added back, so all four leagues are in view again. |

### 2/7 · Leagues & Teams

| Time | Say this (narration) |
|---|---|
| 2:01 | Leagues & Teams: the league table rebuilt from events with Spark SQL (RANK() OVER), plus the title race. |
| 2:11 | Premier League 2015/16: Leicester City champions with 81 points. |
| 2:21 | The title-race chart uses window functions over matchdays. Its metric can be switched: cumulative points, position, form, xG difference. |
| 2:36 | Switched to league position by matchday. |
| 2:46 | And rolling xG difference over the last 5 matches, a measure of chance quality, not just results. |
| 3:00 | Switch league to La Liga: Barcelona champions with 91 points. |
| 3:12 | Team-level stats: home vs away, xG for and against. Home win rate ranges from 41.3% (Premier League) to 48.2% (La Liga). |
| 3:26 | Points correlate with xG difference at r = 0.889, far more than with possession (r = 0.639). |

### 3/7 · Scouting Center

| Time | Say this (narration) |
|---|---|
| 3:40 | Scouting Center: 2,681 player-seasons, aggregated in Spark from events and minutes played. |
| 3:50 | Filter: raise minimum minutes so small samples drop out. |
| 3:58 | The player count updates with the filter. |
| 4:09 | Filter: Position group = Forward. The top-15 chart ranks forwards by the chosen metric. |
| 4:19 | Top scorers 2015/16: Suárez 40, Higuaín 36, Ibrahimović 36. The chart and table follow every filter. |
| 4:36 | Search: typing Vardy narrows the list to one player. |
| 4:50 | Player roles: KMeans (Spark MLlib) on per-90 features. k = 3 was chosen by silhouette (0.407): clusters of 479, 481 and 291 players. |
| 5:04 | Shot map for one player: every shot with its xG and outcome. |
| 5:18 | Pick a player from the list to see that player’s shots on the pitch. |

### 4/7 · Match Center

| Time | Say this (narration) |
|---|---|
| 5:31 | Match Center: relive any of the 1,517 matches: score, xG race, shot map and pass network. (Correction: the pass network is on Leagues & Teams, not Match Center; say "score, match stats, shot map and xG race".) |
| 5:46 | Filter by team: Leicester City. |
| 5:57 | Choose a match from the list. Everything below is recalculated for that match. |
| 6:07 | xG race: cumulative expected goals minute by minute, with goals marked. |
| 6:19 | Shot map: shot size shows xG. Shots come from the silver shots table (37,888 shots in total). |
| 6:31 | Pass network: average positions and pass links between team-mates, from 1.48 M passes. |

### 5/7 · xG Analytics

| Time | Say this (narration) |
|---|---|
| 6:46 | xG Analytics: the Spark MLlib expected-goals model. Logistic Regression, Random Forest and GBT were compared. |
| 6:56 | Train/test split by match (no leakage): 29,980 training shots from 1,215 matches, 7,508 test shots from 302 matches. |
| 7:06 | Selected by test log loss: Logistic Regression, ROC-AUC 0.800, log loss 0.2564, Brier 0.0726. StatsBomb’s own xG: AUC 0.811. |
| 7:20 | Model comparison chart: all three models beat the baseline (AUC 0.500, log loss 0.3169). |
| 7:32 | Calibration: predicted probability vs actual goal rate. Close to the diagonal means probabilities can be trusted. |
| 7:45 | Feature effects: distance, angle, opponents in the shooting cone, body part, and shot type. |
| 8:01 | The model run selector switches between saved model reports. |

### 6/7 · Data Quality

| Time | Say this (narration) |
|---|---|
| 8:13 | Data Quality: what the cleaning stage did, counted per league: 5,321,459 events in, 1,517 matches checked. |
| 8:26 | Cleaning rules R1–R10: clipping off-pitch coordinates, de-duplicating events, standardising team names, checking scores against goals. |
| 8:40 | Missing-value report per column and league, and the score-mismatch check that compares each reported score with the goals counted from events. |
| 8:53 | These reports are written by the pipeline, not by the dashboard, so they are reproducible. |
| 9:07 | The report selector switches between quality reports of different pipeline runs. |

### 7/7 · Findings

| Time | Say this (narration) |
|---|---|
| 9:20 | Findings: what the 2015/16 season tells us, every statement computed from the gold tables. |
| 9:29 | 1. Chance quality explains the table: points vs xG difference r = 0.889. |
| 9:40 | 2. Distance decides goals: conversion 44.7% from 0–6 yd vs 2.3% from 25+ yd. 3. 44.1% conversion with no opponent in the cone vs 4.5% with 3+. |
| 9:55 | 4. Home advantage is real in all four leagues. 5. Late goals: 918 goals came in minutes 75–90+. |
| 10:08 | Limitations: one season, free open data (Ligue 1 has 377 of 380 matches), and xG without tracking data. |

### Summary

| Time | Say this (narration) |
|---|---|
| 10:23 | Summary: Spark for heavy processing (5.3 M events), MLlib for xG and roles, Streamlit for exploration. 118 automated tests pass. |
| 10:34 | Thank you. Questions? |

## 4. Who presents what (suggested)

| Part of the video | Presenter |
|---|---|
| Intro and pipeline | Member 2 (Spark architecture and data pipeline) |
| Data Quality page | Member 1 (Dataset collection and preprocessing) |
| Overview, Leagues & Teams, Findings | Member 3 (EDA and analytical findings) |
| xG Analytics, player roles in Scouting Center | Member 4 (Machine Learning and player clustering) |
| Starting the app, Scouting and Match Center, summary | Member 5 (Dashboard, integration, testing, and presentation) |

## 5. Recording checklist

- [ ] Gold data present: `data/processed/gold/` exists (the dashboard shows a setup screen if not).
- [ ] Dashboard starts without errors in PowerShell; `http://localhost:8501` opens.
- [ ] Every page visited once before recording (cache warm).
- [ ] Sidebar league filter shows all 4 leagues at the start.
- [ ] Browser full screen, zoom 90%, notifications off, no personal tabs visible.
- [ ] Microphone tested (record 10 seconds, play it back).
- [ ] Overview: KPIs shown; remove Ligue 1 and add it back.
- [ ] Leagues & Teams: switch the title-race metric; switch league to La Liga.
- [ ] Scouting Center: minimum minutes slider, Position group = Forward, search "Vardy", player roles, shot map.
- [ ] Match Center: team = Leicester City, pick a match, match stats, shot map, xG race. (The pass network is on Leagues & Teams.)
- [ ] xG Analytics: model comparison, calibration, feature effects.
- [ ] Data Quality: cleaning rules R1–R10, missing values.
- [ ] Findings: the five findings and the limitations.
- [ ] Summary sentence and "Questions?".
- [ ] Length between 8 and 12 minutes; play the file back once fully before submitting.
