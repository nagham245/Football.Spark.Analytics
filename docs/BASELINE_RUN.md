# Baseline run: the original pipeline on our laptop (Day 1)

> **Original baseline (kept for credit and comparison).** This page describes the original project's pipeline on La Liga 2020/21 (35 matches, via statsbombpy). The current project uses StatsBomb 2015/16 for the Premier League, La Liga, Serie A and Ligue 1; see the [README](../README.md) and [report](../report/REPORT.md).

**Goal:** prove the original project runs unchanged before we change anything. These numbers are the "before" column for the report.

| | |
|---|---|
| Date | 2026-12-03 |
| Code | original `src/` (commit `6851aa6`) + our Windows scripts |
| Machine | Windows 10 laptop, Python 3.11.9, Java 21.0.13 (Temurin), PySpark 4.0.5, `local[*]`, 4 GB driver, 8 shuffle partitions |
| Command | `.\scripts\run_windows.ps1` (all 4 stages) |
| Runtime | 8.8 minutes. Most of it is stage 1, which downloads the 35 matches one by one through statsbombpy. |

## Results vs the original authors' `docs/results.md`

| Check | Original | Our run | Match? |
|---|---|---|---|
| Matches loaded | 35 | 35 | ✅ |
| Events | 139,030 | 139,030 | ✅ |
| Messi: shots / goals / xG / xG diff | 195 / 30 / 22.87 / +7.13 | 195 / 30 / 22.87 / +7.13 | ✅ |
| Barcelona: shots / goals / xG diff | 543 / 76 / +3.98 | 543 / 76 / +3.98 | ✅ |
| Shots in the model / goals | n/a | 839 / 111 (13.2% goals) | n/a |
| Model AUC | 0.80 | **0.764** | ⚠️ different |
| Model accuracy | 0.90 | 0.884 | ⚠️ different |
| Model F1 | 0.89 | 0.867 | ⚠️ different |

**Data and analytics reproduce exactly. The model score does not.**
- **Why:** `randomSplit([0.8, 0.2], seed=42)` assigns rows by partition. With a different partition layout (our 8 shuffle partitions vs their setup), the same seed picks different shots for the test set.
- **Why that matters:** the test set has only 173 shots (about 23 goals), so a few shots moving between train and test shift AUC by several points.
- **Viva point:** this supports two of our planned changes:
  - split by **match**, with a fixed list of test matches, so the split is the same on every machine;
  - report **cross-validated** scores with their spread, not one small test split.

## Problems we hit on Windows and fixed

| Problem | Cause | Fix |
|---|---|---|
| Stage 1 stopped at once | `run_windows.ps1` used `$ErrorActionPreference = "Stop"`. Windows PowerShell 5.1 treats a harmless Java warning on stderr as an error. | Judge each stage by its exit code only |
| `CERTIFICATE_VERIFY_FAILED` in statsbombpy | Avast Antivirus HTTPS scanning re-signs connections with its own root certificate. Windows trusts that root, but `requests` (certifi) does not. | `scripts/make_ca_bundle.py` builds certifi + the roots Windows trusts. `setup_env.ps1` uses it automatically. Certificate checks stay on. |

## Run it on your laptop (Day 1 checklist)

```powershell
git clone https://github.com/aaaah969/football-spark-analytics.git
cd football-spark-analytics
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-lock.txt
.\.venv\Scripts\python.exe scripts\make_ca_bundle.py     # only needed with antivirus HTTPS scanning; harmless otherwise
. .\scripts\setup_env.ps1
.\.venv\Scripts\python.exe -m pytest -q                  # expect 9 passed
.\scripts\run_windows.ps1                                # expect 139,030 events, Messi +7.13
```

Also install winutils first (see README → Prerequisites). Then tick your name below.

| Member | pytest 9/9 | Pipeline runs | Read `ingestion.py` + `transformations.py` |
|---|---|---|---|
| Main laptop (repo owner) | ✅ | ✅ | |
| … | | | |
