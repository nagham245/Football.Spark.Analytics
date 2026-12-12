# >> WRITTEN BY OUR TEAM (not in the original repo).
# >> Fetches the raw JSON our Spark ingestion will read: 1 match list per season,
# >> then 1 events file + 1 lineups file per match (415 matches -> 830 files,
# >> about 1.2 GB). 8 threads download in parallel; each file is checked to be
# >> valid JSON and saved under a temporary name first, so a crash never leaves
# >> a broken file. Re-running skips finished files (resumable).
"""Polite, resumable downloader for StatsBomb Open Data (raw GitHub).

Downloads matches, events and lineups for the seasons we analyse into
data/raw/{matches,events,lineups}/. Files already on disk are skipped, and each
file is written to a .part file first, then renamed, so an interrupted run
never leaves a half-written JSON behind. Uses only the standard library, so it
works before the project's requirements are installed.

Usage (from the repo root):
    python scripts/download_statsbomb.py                      # Premier League 2015/16 (~1.1 GB)
    python scripts/download_statsbomb.py --leagues PL LL SA L1  # all four 2015/16 leagues (~4.6 GB)
    python scripts/download_statsbomb.py --seasons 2:27       # explicit competition:season pairs

Data licence: StatsBomb Open Data user agreement. Credit "Data provided by
StatsBomb" in the report and dashboard.
"""
from __future__ import annotations

import argparse
import http.client
import json
import os
import pathlib
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed

BASE = "https://raw.githubusercontent.com/statsbomb/open-data/master/data"
# The four complete 2015/16 leagues in StatsBomb Open Data (competition, season).
LEAGUE_SEASONS = {"PL": (2, 27), "LL": (11, 27), "SA": (12, 27), "L1": (7, 27)}
DEFAULT_SEASONS = [LEAGUE_SEASONS["PL"]]  # Premier League first (~1.1 GB); others via --leagues
HEADERS = {"User-Agent": "football-bigdata-student-project/1.0"}


def fetch(url: str, retries: int = 6, timeout: int = 120) -> bytes:
    delay = 2.0
    for attempt in range(1, retries + 1):
        try:
            req = urllib.request.Request(url, headers=HEADERS)
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.read()
        # >> IncompleteRead = the connection dropped halfway through a file
        # >> (slow network). It is not a URLError, so it is listed explicitly.
        except (urllib.error.URLError, TimeoutError, ConnectionError,
                http.client.IncompleteRead) as exc:
            if isinstance(exc, urllib.error.HTTPError) and exc.code == 404:
                raise
            if attempt == retries:
                raise
            print(f"  retry {attempt}/{retries} for {url}: {exc}", flush=True)
            time.sleep(delay)
            delay = min(delay * 2, 60)
    raise RuntimeError("unreachable")


def save(path: pathlib.Path, data: bytes) -> None:
    json.loads(data)  # refuse to store anything that is not valid JSON
    # >> The process id in the temp name stops two copies of this script that
    # >> run at the same time from overwriting each other's temp file.
    tmp = path.with_suffix(f".json.{os.getpid()}.part")
    tmp.write_bytes(data)
    tmp.replace(path)


def download_one(kind: str, match_id: int, out: pathlib.Path) -> str:
    f = out / kind / f"{match_id}.json"
    if f.exists() and f.stat().st_size > 0:
        return "skip"
    save(f, fetch(f"{BASE}/{kind}/{match_id}.json"))
    return "ok"


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--leagues", nargs="*", default=None, choices=sorted(LEAGUE_SEASONS),
                   help="league codes: PL (Premier League), LL (La Liga), SA (Serie A), L1 (Ligue 1)")
    p.add_argument("--seasons", nargs="*", default=None,
                   help="competition:season pairs, e.g. 2:27 11:27")
    p.add_argument("--out", default="data/raw")
    p.add_argument("--workers", type=int, default=8)
    args = p.parse_args()

    if args.seasons:
        seasons = [tuple(map(int, s.split(":"))) for s in args.seasons]
    elif args.leagues:
        seasons = [LEAGUE_SEASONS[c] for c in args.leagues]
    else:
        seasons = DEFAULT_SEASONS
    out = pathlib.Path(args.out)
    for sub in ("matches", "events", "lineups"):
        (out / sub).mkdir(parents=True, exist_ok=True)

    comp_file = out / "competitions.json"
    if not comp_file.exists():
        save(comp_file, fetch(f"{BASE}/competitions.json"))

    jobs = []
    for comp, season in seasons:
        mfile = out / "matches" / f"{comp}_{season}.json"
        if not mfile.exists():
            save(mfile, fetch(f"{BASE}/matches/{comp}/{season}.json"))
        matches = json.loads(mfile.read_bytes())
        print(f"competition {comp} season {season}: {len(matches)} matches", flush=True)
        jobs += [(kind, m["match_id"]) for m in matches for kind in ("events", "lineups")]

    done = failed = skipped = 0
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futs = {pool.submit(download_one, k, mid, out): (k, mid) for k, mid in jobs}
        for i, fut in enumerate(as_completed(futs), 1):
            k, mid = futs[fut]
            try:
                if fut.result() == "skip":
                    skipped += 1
                else:
                    done += 1
            except Exception as exc:  # keep going; rerun the script to retry
                failed += 1
                print(f"  FAILED {k}/{mid}: {exc}", flush=True)
            if i % 50 == 0 or i == len(futs):
                print(f"  {i}/{len(futs)} files (new {done}, skipped {skipped}, failed {failed})",
                      flush=True)

    print(f"DONE: new {done}, skipped {skipped}, failed {failed}, total {len(jobs)}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
