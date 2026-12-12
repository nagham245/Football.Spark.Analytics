"""Download genuine club crests for the 80 clubs in the 2015/16 data, with licence attribution.

How the right crest is found (no guessing by image search):
  1. Each club is mapped to its English Wikipedia article (CLUB_ARTICLES below), which Wikidata
     resolves to the club's item (redirects followed).
  2. The item must be a football club (instance of / subclass of association football club) in the
     league's country, otherwise the club is skipped.
  3. The crest is the item's "logo image" (P154) statement. P154 can only point to Wikimedia Commons,
     and Commons only hosts freely licensed or public-domain files, so non-free logos that exist only
     on English Wikipedia are never used.
  4. The file's licence, author and source are read from Commons (extmetadata). Files without a
     licence entry are skipped.
  5. A 128 px PNG rendering is downloaded and saved as dashboard/assets/crests/<slug>.png
     (the dashboard looks for exactly this name), then optimised with Pillow if it is installed.

Outputs:
  dashboard/assets/crests/<slug>.png         one per club found
  dashboard/assets/crests/ATTRIBUTION.md     club, file, licence, author, link
  dashboard/assets/crests/crests.json        the same as data
  dashboard/assets/crests/contact_sheet.png  every crest with its club name, for a visual check

Clubs that fail any check keep the initials badge in the dashboard. Run once (needs internet):
    python scripts/fetch_crests.py
The dashboard itself never makes web requests; it only reads these files.
"""
from __future__ import annotations

import argparse
import io
import json
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dashboard"))
import clubs  # noqa: E402

OUT = ROOT / "dashboard" / "assets" / "crests"
UA = {"User-Agent": "football-spark-analytics-crest-fetcher/1.0 (student project; python-urllib)"}
WD_API = "https://www.wikidata.org/w/api.php"
COMMONS_API = "https://commons.wikimedia.org/w/api.php"

# Wikidata items for "association football club" and accepted countries per league.
FOOTBALL_CLUB = "Q476028"
COUNTRIES = {"Premier League": {"Q145", "Q21", "Q25"},   # United Kingdom, England, Wales
             "La Liga": {"Q29"}, "Serie A": {"Q38"}, "Ligue 1": {"Q142", "Q235"}}  # France, Monaco

# team name in the StatsBomb data -> (league, English Wikipedia article)
CLUB_ARTICLES = {
    "AFC Bournemouth": ("Premier League", "AFC Bournemouth"), "Arsenal": ("Premier League", "Arsenal F.C."),
    "Aston Villa": ("Premier League", "Aston Villa F.C."), "Chelsea": ("Premier League", "Chelsea F.C."),
    "Crystal Palace": ("Premier League", "Crystal Palace F.C."), "Everton": ("Premier League", "Everton F.C."),
    "Leicester City": ("Premier League", "Leicester City F.C."), "Liverpool": ("Premier League", "Liverpool F.C."),
    "Manchester City": ("Premier League", "Manchester City F.C."),
    "Manchester United": ("Premier League", "Manchester United F.C."),
    "Newcastle United": ("Premier League", "Newcastle United F.C."),
    "Norwich City": ("Premier League", "Norwich City F.C."), "Southampton": ("Premier League", "Southampton F.C."),
    "Stoke City": ("Premier League", "Stoke City F.C."), "Sunderland": ("Premier League", "Sunderland A.F.C."),
    "Swansea City": ("Premier League", "Swansea City A.F.C."),
    "Tottenham Hotspur": ("Premier League", "Tottenham Hotspur F.C."), "Watford": ("Premier League", "Watford F.C."),
    "West Bromwich Albion": ("Premier League", "West Bromwich Albion F.C."),
    "West Ham United": ("Premier League", "West Ham United F.C."),
    "Athletic Club": ("La Liga", "Athletic Bilbao"), "Atlético Madrid": ("La Liga", "Atlético Madrid"),
    "Barcelona": ("La Liga", "FC Barcelona"), "Celta Vigo": ("La Liga", "RC Celta de Vigo"),
    "Eibar": ("La Liga", "SD Eibar"), "Espanyol": ("La Liga", "RCD Espanyol"), "Getafe": ("La Liga", "Getafe CF"),
    "Granada": ("La Liga", "Granada CF"), "Las Palmas": ("La Liga", "UD Las Palmas"),
    "Levante UD": ("La Liga", "Levante UD"), "Málaga": ("La Liga", "Málaga CF"),
    "RC Deportivo La Coruña": ("La Liga", "Deportivo de La Coruña"), "Rayo Vallecano": ("La Liga", "Rayo Vallecano"),
    "Real Betis": ("La Liga", "Real Betis"), "Real Madrid": ("La Liga", "Real Madrid CF"),
    "Real Sociedad": ("La Liga", "Real Sociedad"), "Sevilla": ("La Liga", "Sevilla FC"),
    "Sporting Gijón": ("La Liga", "Sporting de Gijón"), "Valencia": ("La Liga", "Valencia CF"),
    "Villarreal": ("La Liga", "Villarreal CF"),
    "AC Milan": ("Serie A", "AC Milan"), "AS Roma": ("Serie A", "AS Roma"), "Atalanta": ("Serie A", "Atalanta BC"),
    "Bologna": ("Serie A", "Bologna FC 1909"), "Carpi": ("Serie A", "Carpi FC 1909"),
    "Chievo": ("Serie A", "AC ChievoVerona"), "Empoli": ("Serie A", "Empoli FC"),
    "Fiorentina": ("Serie A", "ACF Fiorentina"), "Frosinone": ("Serie A", "Frosinone Calcio"),
    "Genoa": ("Serie A", "Genoa CFC"), "Hellas Verona": ("Serie A", "Hellas Verona FC"),
    "Inter Milan": ("Serie A", "Inter Milan"), "Juventus": ("Serie A", "Juventus FC"), "Lazio": ("Serie A", "SS Lazio"),
    "Napoli": ("Serie A", "SSC Napoli"), "Palermo": ("Serie A", "Palermo FC"), "Sampdoria": ("Serie A", "UC Sampdoria"),
    "Sassuolo": ("Serie A", "US Sassuolo Calcio"), "Torino": ("Serie A", "Torino FC"),
    "Udinese": ("Serie A", "Udinese Calcio"),
    "AS Monaco": ("Ligue 1", "AS Monaco FC"), "Angers": ("Ligue 1", "Angers SCO"), "Bastia": ("Ligue 1", "SC Bastia"),
    "Bordeaux": ("Ligue 1", "FC Girondins de Bordeaux"), "Gazélec Ajaccio": ("Ligue 1", "Gazélec Ajaccio"),
    "Guingamp": ("Ligue 1", "En Avant Guingamp"), "Lille": ("Ligue 1", "Lille OSC"), "Lorient": ("Ligue 1", "FC Lorient"),
    "Lyon": ("Ligue 1", "Olympique Lyonnais"), "Montpellier": ("Ligue 1", "Montpellier HSC"),
    "Nantes": ("Ligue 1", "FC Nantes"), "OGC Nice": ("Ligue 1", "OGC Nice"),
    "Olympique de Marseille": ("Ligue 1", "Olympique de Marseille"),
    "Paris Saint-Germain": ("Ligue 1", "Paris Saint-Germain FC"), "Rennes": ("Ligue 1", "Stade Rennais FC"),
    "Saint-Étienne": ("Ligue 1", "AS Saint-Étienne"), "Stade Malherbe Caen": ("Ligue 1", "Stade Malherbe Caen"),
    "Stade de Reims": ("Ligue 1", "Stade de Reims"), "Toulouse": ("Ligue 1", "Toulouse FC"),
    "Troyes": ("Ligue 1", "ES Troyes AC"),
}


def get_json(url: str, params: dict) -> dict:
    q = urllib.parse.urlencode({**params, "format": "json", "formatversion": 2})
    for attempt in range(4):
        try:
            with urllib.request.urlopen(urllib.request.Request(f"{url}?{q}", headers=UA), timeout=60) as r:
                return json.loads(r.read().decode("utf-8"))
        except Exception:  # noqa: BLE001 - retried, then raised
            if attempt == 3:
                raise
            time.sleep(2 ** attempt)
    raise RuntimeError("unreachable")


def get_bytes(url: str) -> bytes:
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=60) as r:
        return r.read()


def _ids(claims: dict, prop: str) -> set[str]:
    out = set()
    for c in claims.get(prop, []):
        v = c.get("mainsnak", {}).get("datavalue", {}).get("value")
        if isinstance(v, dict) and "id" in v:
            out.add(v["id"])
    return out


def pick_logo(claims: dict) -> str | None:
    """P154 value: preferred rank first, then the statement with no end date and the latest start date."""
    cands = [c for c in claims.get("P154", []) if c.get("rank") != "deprecated"
             and c.get("mainsnak", {}).get("datavalue")]
    if not cands:
        return None

    def key(c):
        q = c.get("qualifiers", {})
        start = q.get("P580", [{}])[0].get("datavalue", {}).get("value", {}).get("time", "") if "P580" in q else ""
        ended = "P582" in q
        return (c.get("rank") == "preferred", not ended, start)

    return max(cands, key=key)["mainsnak"]["datavalue"]["value"]


def is_football_club(claims: dict) -> bool:
    kinds = _ids(claims, "P31") | _ids(claims, "P279")
    return FOOTBALL_CLUB in kinds or any(k in kinds for k in ("Q103229495", "Q847017", "Q12973014"))


def resolve(article: str) -> tuple[str, dict] | None:
    data = get_json(WD_API, {"action": "wbgetentities", "sites": "enwiki", "titles": article,
                             "props": "claims|labels", "languages": "en", "redirects": "yes"})
    for qid, ent in (data.get("entities") or {}).items():
        if qid.startswith("Q") and "claims" in ent:
            return qid, ent["claims"]
    return None


def file_info(filename: str, width: int) -> dict | None:
    data = get_json(COMMONS_API, {"action": "query", "titles": f"File:{filename}", "prop": "imageinfo",
                                  "iiprop": "url|extmetadata|size|mime", "iiurlwidth": width})
    pages = data.get("query", {}).get("pages", [])
    if not pages or "imageinfo" not in pages[0]:
        return None
    ii = pages[0]["imageinfo"][0]
    md = {k: v.get("value", "") for k, v in ii.get("extmetadata", {}).items()}
    import re
    strip = lambda s: re.sub(r"<[^>]+>", "", s or "").strip()  # noqa: E731
    return {"thumb": ii.get("thumburl") or ii.get("url"), "page": ii.get("descriptionurl"),
            "license": strip(md.get("LicenseShortName")), "license_url": md.get("LicenseUrl", ""),
            "artist": strip(md.get("Artist")) or "unknown", "credit": strip(md.get("Credit")),
            "usage_terms": strip(md.get("UsageTerms")), "non_free": md.get("NonFree", "")}


def optimise(png: bytes, size: int) -> bytes:
    try:
        from PIL import Image
    except ImportError:
        return png
    im = Image.open(io.BytesIO(png)).convert("RGBA")
    im.thumbnail((size, size), Image.LANCZOS)
    buf = io.BytesIO()
    im.save(buf, "PNG", optimize=True)
    return buf.getvalue()


def contact_sheet(rows: list[dict], path: Path) -> None:
    try:
        from PIL import Image, ImageDraw
    except ImportError:
        return
    cols, cell = 8, 150
    n = len(rows)
    sheet = Image.new("RGB", (cols * cell, ((n + cols - 1) // cols) * cell), (15, 27, 51))
    d = ImageDraw.Draw(sheet)
    for i, r in enumerate(rows):
        x, y = (i % cols) * cell, (i // cols) * cell
        im = Image.open(OUT / r["file"]).convert("RGBA")
        im.thumbnail((96, 96))
        sheet.paste(im, (x + (cell - im.width) // 2, y + 10), im)
        d.text((x + 6, y + 118), r["team"][:22], fill=(238, 242, 248))
    sheet.save(path)


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--size", type=int, default=128, help="max width/height of the saved PNG")
    p.add_argument("--only", nargs="*", help="limit to these team names")
    a = p.parse_args(argv)
    OUT.mkdir(parents=True, exist_ok=True)
    rows, problems = [], []
    for team, (league, article) in CLUB_ARTICLES.items():
        if a.only and team not in a.only:
            continue
        try:
            hit = resolve(article)
            if not hit:
                problems.append((team, f"no Wikidata item for article '{article}'"))
                continue
            qid, claims = hit
            if not is_football_club(claims):
                problems.append((team, f"{qid} is not tagged as a football club"))
                continue
            if not (_ids(claims, "P17") & COUNTRIES[league]):
                problems.append((team, f"{qid} country {_ids(claims, 'P17')} does not match {league}"))
                continue
            logo = pick_logo(claims)
            if not logo:
                problems.append((team, f"{qid} has no logo image (P154) on Commons"))
                continue
            info = file_info(logo, a.size * 2)
            if not info or not info["license"] or info["non_free"]:
                problems.append((team, f"{logo}: no free licence information"))
                continue
            png = optimise(get_bytes(info["thumb"]), a.size)
            fname = f"{clubs.slug(team)}.png"
            (OUT / fname).write_bytes(png)
            rows.append({"team": team, "league": league, "wikidata": qid, "commons_file": logo, "file": fname,
                         "license": info["license"], "license_url": info["license_url"], "author": info["artist"],
                         "source": info["page"], "bytes": len(png)})
            print(f"ok   {team:28s} {qid:10s} {info['license']:22s} {logo}")
            time.sleep(0.3)  # be polite to the APIs
        except Exception as exc:  # noqa: BLE001 - one club's failure must not stop the rest
            problems.append((team, f"error: {exc}"))
    for team, why in problems:
        print(f"skip {team:28s} {why}  -> initials badge")

    (OUT / "crests.json").write_text(json.dumps(rows, indent=1, ensure_ascii=False), encoding="utf-8")
    md = ["# Club crest attribution", "",
          "Downloaded by `scripts/fetch_crests.py` from Wikimedia Commons. Each file is the club's *logo image* "
          "(P154) on its Wikidata item; Commons hosts only freely licensed or public-domain files. The crest shown "
          "is the one Wikidata currently lists, which may differ from the badge the club used in 2015/16.", "",
          "Crests are also trademarks of their clubs: they are used here only to identify the clubs in a "
          "non-commercial student project, which does not imply endorsement.", "",
          "| Club | League | File | Licence | Author | Source |", "|---|---|---|---|---|---|"]
    for r in sorted(rows, key=lambda r: (r["league"], r["team"])):
        lic = f"[{r['license']}]({r['license_url']})" if r["license_url"] else r["license"]
        md.append(f"| {r['team']} | {r['league']} | `{r['file']}` | {lic} | {r['author'].replace('|', '/')} | "
                  f"[{r['commons_file']}]({r['source']}) |")
    if problems:
        md += ["", "## Clubs without a crest (initials badge shown)", ""]
        md += [f"- {t}: {w}" for t, w in problems]
    (OUT / "ATTRIBUTION.md").write_text("\n".join(md) + "\n", encoding="utf-8")
    contact_sheet(rows, OUT / "contact_sheet.png")
    print(f"\n{len(rows)} crests saved, {len(problems)} clubs fall back to the initials badge. "
          f"Check {OUT / 'contact_sheet.png'} before presenting.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
