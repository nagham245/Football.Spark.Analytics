# Data

## Source and attribution

All match data comes from **[StatsBomb Open Data](https://github.com/statsbomb/open-data)**, made freely
available by StatsBomb (now part of Hudl). Data © StatsBomb. Use is subject to the
[StatsBomb Open Data user agreement](https://github.com/statsbomb/open-data/blob/master/LICENSE.pdf), which asks
anyone publishing work based on the data to credit StatsBomb as the source and display the StatsBomb logo where
possible. This project credits StatsBomb in this file, the README, the report, the slides and on every dashboard
page.

## What we use

The 2015/16 season (`season_id = 27`) of four leagues:

| Code | League | competition_id | Matches |
|---|---|---:|---:|
| PL | Premier League | 2 | 380 |
| LL | La Liga | 11 | 380 |
| SA | Serie A | 12 | 380 |
| L1 | Ligue 1 | 7 | 377 (3 matches are not in the open data) |

For each match there is one events file (every on-ball action with pitch coordinates and, for shots,
a freeze frame of player positions) and one lineups file. The four `matches/<competition>_<season>.json`
files list the matches. The four leagues together are about 4.3 GB of raw JSON (Premier League alone ≈1.1 GB).

## How to get it

The raw data is **not committed** (it is large and owned by StatsBomb). Download it with:

```powershell
.\.venv\Scripts\python.exe scripts\download_statsbomb.py --leagues PL            # Premier League only
.\.venv\Scripts\python.exe scripts\download_statsbomb.py --leagues PL LL SA L1   # all four leagues
```

The downloader is resumable, validates every file as JSON and writes atomically into `data/raw/`
(`competitions.json`, `matches/`, `events/`, `lineups/`).

## Layers (medallion layout)

| Folder | Written by | Contents |
|---|---|---|
| `data/raw/` | `scripts/download_statsbomb.py` | JSON exactly as published. **Never modified.** |
| `data/processed/bronze/` | `src/bronze.py` | Lossless Parquet copy of the JSON with explicit schemas, `match_id` and league keys, partitioned by `competition_id/season_id` |
| `data/processed/silver/` | `src/clean.py` | Cleaned tables: events, shots (with freeze-frame features), passes, matches, player minutes |
| `data/processed/gold/` | `src/analytics.py`, `src/xg_model.py`, `src/player_roles.py` | Small aggregated tables read by the notebook and the dashboard |
| `data/processed/models/` | `src/xg_model.py` | Saved Spark ML pipeline of the best xG model |

All of `data/raw/` and `data/processed/` are ignored by git. Set the environment variable `FSA_DATA_DIR` to keep
the data somewhere else.
