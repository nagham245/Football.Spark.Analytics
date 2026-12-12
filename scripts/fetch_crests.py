"""Download genuine club crests for the 80 clubs in the 2015/16 data, with licence attribution.

How the right crest is found (no guessing by image search):
  1. Each club is mapped to its English Wikipedia article (CLUB_ARTICLES below), which Wikidata
     resolves to the club's item (redirects followed).
  2. The item must be a football club (Wikidata type, or a {{Infobox football club}} in the article) in
     the league's country, otherwise the club is skipped.
  3. The crest is the item's "logo image" (P154) on Wikimedia Commons when that file has a free licence
     (licence, author and source read from Commons).
  4. Otherwise it is the crest in the {{Infobox football club}} of the same English Wikipedia article,
     usually a non-free logo, recorded as such (--free-only turns this off).
  5. The download must decode as an image; it is trimmed, fitted and centred on a transparent 128 x 128
     square and saved as dashboard/assets/crests/<slug>.png (the dashboard looks for exactly this name).

Outputs:
  dashboard/assets/crests/<slug>.png         one per club found
  dashboard/assets/crests/ATTRIBUTION.md     club, file, licence, author, link
  dashboard/assets/crests/crests.json        the same as data (also what makes a re-run resume)
  dashboard/assets/crests/contact_sheet.png  all 80 clubs with crest and name (MISSING if none)

Network handling: timeouts, dropped connections, HTTP 429 and HTTP 5xx are retried with exponential
backoff and jitter (HTTP 429 honours Retry-After). Other HTTP 4xx errors are permanent and not retried.
A club that still fails is reported and skipped; the run carries on with the next club.

Resuming: progress is saved after every club. A re-run skips clubs whose crest is already in
crests.json and whose image file is present and valid, and only retries the rest. Use --force to
check and download every club again.

Clubs that fail any check keep the initials badge in the dashboard. Run (needs internet):
    python scripts/fetch_crests.py
    python scripts/fetch_crests.py --ipv4              # if connections time out (broken IPv6 route)
    python scripts/fetch_crests.py --proxy http://host:port
    python scripts/fetch_crests.py --only "Leicester City" "Barcelona" --timeout 60
The dashboard itself never makes web requests; it only reads these files.
"""
from __future__ import annotations

import argparse
import http.client
import io
import json
import os
import random
import re
import socket
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dashboard"))
import clubs  # noqa: E402

OUT = ROOT / "dashboard" / "assets" / "crests"
# Wikimedia asks automated clients for a descriptive User-Agent and may block generic ones.
UA = {"User-Agent": "FootballSparkAnalytics-CrestFetcher/1.1 "
                    "(student project; https://github.com/nagham245/Football.Spark.Analytics) python-urllib",
      "Accept-Encoding": "identity"}
WD_API = "https://www.wikidata.org/w/api.php"
COMMONS_API = "https://commons.wikimedia.org/w/api.php"
EN_API = "https://en.wikipedia.org/w/api.php"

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



# ---------------------------------------------------------------- network ----

class FetchError(Exception):
    """A request that failed for good (retries used up, or a permanent error)."""


class PermanentHTTPError(FetchError):
    """HTTP 4xx other than 408/425/429: retrying would give the same answer."""

    def __init__(self, code: int, url: str):
        super().__init__(f"HTTP {code} for {_short(url)}")
        self.code = code


RETRY_HTTP = {408, 425, 429, 500, 502, 503, 504}   # 5xx not listed here are retried too, see _retryable
NET = {"timeout": 30.0, "retries": 5, "backoff": 2.0, "max_wait": 60.0}
_sleep = time.sleep          # replaced in tests
_opener = urllib.request.build_opener()


def log(msg: str) -> None:
    print(msg, flush=True)


def _short(url: str) -> str:
    u = urllib.parse.urlsplit(url)
    return f"{u.netloc}{u.path}"


def _open(url: str) -> bytes:
    with _opener.open(urllib.request.Request(url, headers=UA), timeout=NET["timeout"]) as r:
        return r.read()


def _reason(exc: BaseException) -> str:
    inner = getattr(exc, "reason", None)
    text = f"{type(exc).__name__}: {inner if inner is not None else exc}"
    return text[:160]


def _retryable(exc: BaseException) -> bool:
    if isinstance(exc, ssl.SSLCertVerificationError):
        return False
    if isinstance(exc, urllib.error.HTTPError):
        return exc.code in RETRY_HTTP or 500 <= exc.code < 600
    if isinstance(exc, urllib.error.URLError):
        # A certificate problem will not fix itself; everything else (timeouts, refused, reset, DNS) may.
        return not isinstance(exc.reason, ssl.SSLCertVerificationError)
    return isinstance(exc, (TimeoutError, socket.timeout, ConnectionError, http.client.HTTPException, OSError))


def backoff_delay(attempt: int, retry_after: float | None = None) -> float:
    """Exponential backoff with jitter: base * 2^(attempt-1), plus up to one base of random jitter."""
    if retry_after is not None:
        return min(NET["max_wait"], retry_after + random.uniform(0, 1))
    base = NET["backoff"]
    return min(NET["max_wait"], base * 2 ** (attempt - 1) + random.uniform(0, base))


def _retry_after(exc: urllib.error.HTTPError) -> float | None:
    try:
        return max(0.0, float(exc.headers.get("Retry-After")))
    except (TypeError, ValueError, AttributeError):
        return None


def fetch(url: str) -> bytes:
    """GET with retries for transient failures. Raises FetchError when it gives up."""
    tries = max(1, int(NET["retries"]))
    for attempt in range(1, tries + 1):
        try:
            return _open(url)
        except Exception as exc:  # noqa: BLE001 - classified below
            if isinstance(exc, urllib.error.HTTPError) and not _retryable(exc):
                raise PermanentHTTPError(exc.code, url) from exc
            if not _retryable(exc):
                raise FetchError(f"{_reason(exc)} for {_short(url)}") from exc
            if attempt == tries:
                raise FetchError(f"gave up after {tries} attempts: {_reason(exc)} for {_short(url)}") from exc
            wait = backoff_delay(attempt, _retry_after(exc) if isinstance(exc, urllib.error.HTTPError) else None)
            log(f"      retry {attempt}/{tries - 1} in {wait:.1f}s ({_reason(exc)})")
            _sleep(wait)
    raise AssertionError("unreachable")


def get_json(url: str, params: dict) -> dict:
    q = urllib.parse.urlencode({**params, "format": "json", "formatversion": 2})
    raw = fetch(f"{url}?{q}")
    try:
        return json.loads(raw.decode("utf-8"))
    except ValueError as exc:
        raise FetchError(f"not JSON from {_short(url)} ({raw[:60]!r})") from exc


def get_bytes(url: str) -> bytes:
    return fetch(url)


def configure_network(ipv4: bool = False, proxy: str | None = None) -> None:
    """--ipv4 stops Python trying a broken IPv6 route first; --proxy sets the HTTP(S) proxy explicitly.
    Without --proxy, Python uses HTTPS_PROXY/HTTP_PROXY or the Windows proxy settings."""
    global _opener
    handlers = [urllib.request.ProxyHandler({"http": proxy, "https": proxy})] if proxy else []
    _opener = urllib.request.build_opener(*handlers)
    if ipv4 and not getattr(socket.getaddrinfo, "_ipv4_only", False):
        original = socket.getaddrinfo

        def only_ipv4(host, port, family=0, *args, **kwargs):
            return original(host, port, socket.AF_INET, *args, **kwargs)

        only_ipv4._ipv4_only = True
        socket.getaddrinfo = only_ipv4


def preflight() -> None:
    """One small request to each API so a blocked network fails once, with hints, not 80 times."""
    for name, api in (("Wikidata", WD_API), ("Commons", COMMONS_API), ("English Wikipedia", EN_API)):
        try:
            get_json(api, {"action": "query", "meta": "siteinfo"})
            log(f"  {name} API reachable")
        except FetchError as exc:
            proxies = {k: v for k, v in urllib.request.getproxies().items() if k in ('http', 'https')}
            raise FetchError(
                f"cannot reach the {name} API: {exc}\n"
                f"  Python sees these proxy settings: {proxies or 'none'}\n"
                "  Try: --ipv4 (fixes most WinError 10060 timeouts when PowerShell works), "
                "--timeout 60, or --proxy http://host:port if your network uses a proxy.") from exc


# --------------------------------------------------------- club checks ----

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


def file_info(filename: str, width: int, api: str = COMMONS_API) -> dict | None:
    data = get_json(api, {"action": "query", "titles": f"File:{filename}", "prop": "imageinfo",
                                  "iiprop": "url|extmetadata|size|mime", "iiurlwidth": width})
    pages = data.get("query", {}).get("pages", [])
    if not pages or "imageinfo" not in pages[0]:
        return None
    ii = pages[0]["imageinfo"][0]
    md = {k: v.get("value", "") for k, v in ii.get("extmetadata", {}).items()}
    strip = lambda s: re.sub(r"<[^>]+>", "", s or "").strip()  # noqa: E731
    return {"thumb": ii.get("thumburl") or ii.get("url"), "page": ii.get("descriptionurl"),
            "license": strip(md.get("LicenseShortName")), "license_url": md.get("LicenseUrl", ""),
            "artist": strip(md.get("Artist")) or "unknown", "credit": strip(md.get("Credit")),
            "usage_terms": strip(md.get("UsageTerms")), "non_free": md.get("NonFree", "")}


IMAGE_EXT = (".svg", ".png", ".gif", ".jpg", ".jpeg", ".webp")
INFOBOX_KEYS = ("image", "logo", "crest", "badge")


def article_wikitext(article: str) -> str:
    """Lead section of the club's English Wikipedia article (redirects followed)."""
    data = get_json(EN_API, {"action": "query", "prop": "revisions", "rvprop": "content", "rvslots": "main",
                             "rvsection": 0, "titles": article, "redirects": 1})
    pages = data.get("query", {}).get("pages", [])
    try:
        return pages[0]["revisions"][0]["slots"]["main"]["content"]
    except (IndexError, KeyError, TypeError):
        return ""


def has_football_infobox(wikitext: str) -> bool:
    return re.search(r"\{\{\s*Infobox[ _]football[ _]club\b", wikitext, re.I) is not None


def infobox_crest(wikitext: str) -> str | None:
    """File name in the 'image' (or logo/crest/badge) field of {{Infobox football club}}: by the template's
    convention that field holds the club's crest. Returns None if there is no such infobox or field."""
    m = re.search(r"\{\{\s*Infobox[ _]football[ _]club\b", wikitext, re.I)
    if not m:
        return None
    body = re.sub(r"<!--.*?-->", "", wikitext[m.end():], flags=re.S)
    for key in INFOBOX_KEYS:
        f = re.search(rf"^[ \t]*\|[ \t]*{key}[ \t]*=[ \t]*(.+?)[ \t]*$", body, re.M | re.I)
        if not f:
            continue
        v = f.group(1)
        v = re.sub(r"^\[\[\s*(?:File|Image)\s*:", "", v, flags=re.I)
        v = re.sub(r"^(?:File|Image)\s*:", "", v, flags=re.I)
        v = v.split("|")[0].split("]]")[0].strip()
        if v.lower().endswith(IMAGE_EXT):
            return v.replace("_", " ")
    return None


def contact_sheet(rows: dict[str, dict], path: Path) -> None:
    """Every club in the data, in league order, with its crest and name; clubs without one say MISSING."""
    from PIL import Image, ImageDraw
    teams = sorted(CLUB_ARTICLES, key=lambda t: (list(COUNTRIES).index(CLUB_ARTICLES[t][0]), t))
    cols, cell = 10, 150
    sheet = Image.new("RGB", (cols * cell, ((len(teams) + cols - 1) // cols) * cell), (15, 27, 51))
    d = ImageDraw.Draw(sheet)
    for i, team in enumerate(teams):
        x, y = (i % cols) * cell, (i // cols) * cell
        r = rows.get(team)
        if r and valid_image(path.parent / r["file"]):
            with Image.open(path.parent / r["file"]) as im:
                im = im.convert("RGBA")
                im.thumbnail((96, 96))
                sheet.paste(im, (x + (cell - im.width) // 2, y + 10), im)
        else:
            d.rectangle([x + 27, y + 10, x + 123, y + 106], outline=(226, 80, 80), width=2)
            d.text((x + 50, y + 52), "MISSING", fill=(226, 80, 80))
        d.text((x + 6, y + 116), team[:24], fill=(238, 242, 248))
        d.text((x + 6, y + 131), CLUB_ARTICLES[team][0], fill=(150, 160, 180))
    sheet.save(path)


# -------------------------------------------------------- image handling ----

def to_png(raw: bytes, size: int) -> bytes:
    """Decode the download (rejects HTML error pages and truncated files) and save it as an optimised PNG."""
    from PIL import Image
    try:
        im = Image.open(io.BytesIO(raw))
        im.load()
    except Exception as exc:  # noqa: BLE001 - any decode problem means the file is not usable
        raise ValueError(f"downloaded file is not a valid image ({type(exc).__name__})") from exc
    return _square_png(im, size)


def _square_png(im, size: int) -> bytes:
    """Fit inside size x size, keep the aspect ratio, centre on a transparent square canvas."""
    from PIL import Image
    im = im.convert("RGBA")
    bbox = im.getbbox()                      # trim empty transparent margins first
    if bbox:
        im = im.crop(bbox)
    im.thumbnail((size, size), Image.LANCZOS)
    canvas = Image.new("RGBA", (size, size), (0, 0, 0, 0))
    canvas.paste(im, ((size - im.width) // 2, (size - im.height) // 2), im)
    buf = io.BytesIO()
    canvas.save(buf, "PNG", optimize=True)
    return buf.getvalue()


def normalise_existing(rows: dict[str, dict], out: Path, size: int) -> int:
    """Bring crests from earlier runs to the same square size (no download). Returns how many changed."""
    from PIL import Image
    changed = 0
    for r in rows.values():
        path = out / r["file"]
        if not valid_image(path):
            continue
        with Image.open(path) as im:
            if im.size == (size, size):
                continue
            im.load()
            data = _square_png(im, size)
        _write_atomic(path, data)
        changed += 1
    return changed


def valid_image(path: Path) -> bool:
    """True for a readable PNG on disk (used to decide whether a crest can be reused on a re-run)."""
    try:
        if path.stat().st_size == 0 or path.read_bytes()[:8] != b"\x89PNG\r\n\x1a\n":
            return False
        from PIL import Image
        with Image.open(path) as im:
            im.verify()
        return True
    except Exception:  # noqa: BLE001
        return False


def _write_atomic(path: Path, data: bytes) -> None:
    tmp = path.with_name(path.name + ".part")
    tmp.write_bytes(data)
    os.replace(tmp, path)


REQUIRED_ROW = ("team", "league", "wikidata", "commons_file", "file", "license", "author", "source")


def load_previous(out: Path) -> dict[str, dict]:
    try:
        rows = json.loads((out / "crests.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return {r["team"]: r for r in rows if isinstance(r, dict) and all(r.get(k) for k in REQUIRED_ROW)}


def reusable(row: dict | None, team: str, out: Path) -> bool:
    """A crest is reused only if it was verified before (full attribution row) and its file is intact."""
    return bool(row) and row["team"] == team and row["file"] == f"{clubs.slug(team)}.png" \
        and row["league"] == CLUB_ARTICLES[team][0] and valid_image(out / row["file"])


def process_club(team: str, league: str, article: str, size: int, out: Path, free_only: bool = False) -> dict:
    """Run every check for one club and save its crest. Raises Skip (a check failed) or FetchError.

    Identity checks (always): the hand-picked article resolves to a Wikidata item that is a football club in
    the league's country. Sources, in order:
      1. the item's logo image (P154) on Commons, when it has a free licence;
      2. otherwise the crest in the infobox of the same English Wikipedia article (often a non-free logo,
         recorded as such). --free-only turns this off.
    """
    hit = resolve(article)
    if not hit:
        raise Skip(f"no Wikidata item for article '{article}'")
    qid, claims = hit
    wikitext: str | None = None

    def lead() -> str:
        nonlocal wikitext
        if wikitext is None:
            wikitext = article_wikitext(article)
        return wikitext

    if not is_football_club(claims) and not has_football_infobox(lead()):
        raise Skip(f"{qid} is not tagged as a football club and its article has no football club infobox")
    countries = _ids(claims, "P17")
    if countries and not (countries & COUNTRIES[league]):
        raise Skip(f"{qid} country {countries} does not match {league}")
    if not countries and not has_football_infobox(lead()):
        raise Skip(f"{qid} has no country on Wikidata and no football club infobox")

    reasons = []
    logo = pick_logo(claims)
    info, source_kind = None, ""
    if logo:
        info = file_info(logo, size * 2)
        if info and info["license"] and not info["non_free"] and info["thumb"]:
            source_kind = "Wikimedia Commons (Wikidata P154)"
        else:
            reasons.append(f"{logo}: no free licence information")
            info = None
    else:
        reasons.append(f"{qid} has no logo image (P154) on Commons")
    if info is None and not free_only:
        logo = infobox_crest(lead())
        if logo:
            info = file_info(logo, size * 2, api=EN_API)
            if info and info["thumb"]:
                source_kind = "English Wikipedia infobox"
                if not info["license"] or info["non_free"]:
                    info["license"] = info["license"] or "Non-free logo"
                    info["license"] += " (used on Wikipedia under fair use)"
            else:
                reasons.append(f"infobox file {logo} not found on Wikipedia")
                info = None
        else:
            reasons.append(f"no crest in the infobox of '{article}'")
    if info is None:
        raise Skip("; ".join(reasons))
    try:
        png = to_png(get_bytes(info["thumb"]), size)
    except ValueError as exc:
        raise FetchError(str(exc)) from exc
    fname = f"{clubs.slug(team)}.png"
    _write_atomic(out / fname, png)
    return {"team": team, "league": league, "wikidata": qid, "commons_file": logo, "file": fname,
            "license": info["license"], "license_url": info["license_url"], "author": info["artist"],
            "source": info["page"], "source_kind": source_kind, "bytes": len(png)}


class Skip(Exception):
    """A club failed a validation check; it keeps the initials badge."""


def write_outputs(rows: dict[str, dict], skipped: dict[str, str], failed: dict[str, str], out: Path) -> None:
    ordered = [rows[t] for t in CLUB_ARTICLES if t in rows]
    _write_atomic(out / "crests.json", json.dumps(ordered, indent=1, ensure_ascii=False).encode("utf-8"))
    md = ["# Club crest attribution", "",
          "Downloaded by `scripts/fetch_crests.py`. For every club the script first confirms the identity: the "
          "club's English Wikipedia article (a hand-checked list in the script) must belong to a Wikidata item "
          "that is a football club in the league's country. The crest then comes from the item's *logo image* "
          "(P154) on Wikimedia Commons when that file is freely licensed, and otherwise from the infobox of the "
          "same Wikipedia article. The crest is the one in use today, which may differ from the 2015/16 badge.", "",
          "**Trademarks.** Club crests are trademarks and, for most clubs, copyrighted logos of their clubs. "
          "They are used here only to identify the clubs in a non-commercial academic project; this implies no "
          "endorsement or affiliation. Files marked non-free are not freely licensed and should not be reused "
          "outside this project.", "",
          "| Club | League | File | Source | Licence | Author | Original file |", "|---|---|---|---|---|---|---|"]
    for r in sorted(ordered, key=lambda r: (r["league"], r["team"])):
        lic = f"[{r['license']}]({r['license_url']})" if r.get("license_url") else r["license"]
        kind = r.get("source_kind") or "Wikimedia Commons (Wikidata P154)"
        md.append(f"| {r['team']} | {r['league']} | `{r['file']}` | {kind} | {lic} | "
                  f"{r['author'].replace('|', '/')} | [{r['commons_file']}]({r['source']}) |")
    if skipped:
        md += ["", "## Clubs without a crest (initials badge shown)", ""]
        md += [f"- {t}: {w}" for t, w in skipped.items()]
    if failed:
        md += ["", "## Not downloaded yet (request errors; re-run the script to retry)", ""]
        md += [f"- {t}: {w}" for t, w in failed.items()]
    _write_atomic(out / "ATTRIBUTION.md", ("\n".join(md) + "\n").encode("utf-8"))


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--size", type=int, default=128, help="max width/height of the saved PNG")
    p.add_argument("--only", nargs="*", help="limit to these team names")
    p.add_argument("--force", action="store_true", help="check and download every club again")
    p.add_argument("--free-only", action="store_true",
                   help="only freely licensed Commons crests (no Wikipedia infobox fallback)")
    p.add_argument("--timeout", type=float, default=NET["timeout"], help="seconds per request (default 30)")
    p.add_argument("--retries", type=int, default=NET["retries"], help="attempts per request (default 5)")
    p.add_argument("--backoff", type=float, default=NET["backoff"], help="first retry wait in seconds (default 2)")
    p.add_argument("--ipv4", action="store_true", help="connect over IPv4 only")
    p.add_argument("--proxy", help="HTTP(S) proxy URL, e.g. http://proxy:8080")
    p.add_argument("--out", type=Path, default=OUT, help=argparse.SUPPRESS)
    p.add_argument("--no-preflight", action="store_true", help=argparse.SUPPRESS)
    a = p.parse_args(argv)
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(errors="replace")  # accented club names on any Windows console
    try:
        import PIL  # noqa: F401
    except ImportError:
        log("Pillow is needed to check and resize the images: python -m pip install pillow")
        return 2
    unknown = [t for t in (a.only or []) if t not in CLUB_ARTICLES]
    if unknown:
        log(f"Unknown team name(s): {unknown}. Use the names in CLUB_ARTICLES.")
        return 2
    NET.update(timeout=a.timeout, retries=a.retries, backoff=a.backoff)
    configure_network(ipv4=a.ipv4, proxy=a.proxy)
    out: Path = a.out
    out.mkdir(parents=True, exist_ok=True)

    previous = load_previous(out)
    rows = dict(previous)      # verified crests are kept unless a club now fails a check
    skipped: dict[str, str] = {}
    failed: dict[str, str] = {}
    teams = [t for t in CLUB_ARTICLES if not a.only or t in a.only]
    log(f"Crest fetcher: {len(teams)} clubs, timeout {NET['timeout']:g}s, {NET['retries']} attempts per request"
        f"{', IPv4 only' if a.ipv4 else ''}{', proxy ' + a.proxy if a.proxy else ''}")
    if not a.no_preflight:
        try:
            preflight()
        except FetchError as exc:
            log(f"\nStopped before downloading anything: {exc}")
            return 3

    reused = new = 0
    try:
        for i, team in enumerate(teams, 1):
            league, article = CLUB_ARTICLES[team]
            tag = f"[{i:2d}/{len(teams)}] {team}"
            if not a.force and reusable(previous.get(team), team, out):
                reused += 1
                log(f"{tag}: already downloaded, kept")
                continue
            log(f"{tag}: checking '{article}'")
            try:
                rows[team] = process_club(team, league, article, a.size, out, free_only=a.free_only)
                new += 1
                r = rows[team]
                log(f"      ok   {r['wikidata']}  {r.get('source_kind', '')}  {r['license']}  {r['commons_file']}")
            except Skip as exc:
                skipped[team] = str(exc)
                log(f"      skip {exc} -> initials badge")
            except FetchError as exc:
                failed[team] = str(exc)
                log(f"      FAILED {exc}")
            except Exception as exc:  # noqa: BLE001 - one club must not stop the run
                failed[team] = f"{type(exc).__name__}: {exc}"
                log(f"      FAILED unexpected {type(exc).__name__}: {exc}")
            old = previous.get(team)
            if old and (team in skipped or (team in failed and not valid_image(out / old["file"]))):
                # A club that now fails a check, or whose earlier file is damaged, loses its crest.
                # Only files listed in crests.json (written by this script) are ever deleted.
                rows.pop(team, None)
                (out / old["file"]).unlink(missing_ok=True)
            write_outputs(rows, skipped, failed, out)   # save progress after every club
            _sleep(0.3)                                # be polite to the APIs
    except KeyboardInterrupt:
        write_outputs(rows, skipped, failed, out)
        log("\nInterrupted. Progress is saved; run the script again to continue.")
        return 130

    resized = normalise_existing(rows, out, a.size)
    if resized:
        log(f"Resized {resized} crests from earlier runs to {a.size}x{a.size}.")
    write_outputs(rows, skipped, failed, out)
    contact_sheet(rows, out / "contact_sheet.png")
    log(f"\n{len(rows)} crests in total ({new} new, {reused} kept from earlier runs). "
        f"{len(skipped)} clubs failed a check and keep the initials badge. "
        f"{len(failed)} clubs hit request errors.")
    if failed:
        log("Run the script again to retry only the failed clubs: " + ", ".join(failed))
    missing = [t for t in CLUB_ARTICLES if t not in rows]
    log(f"{len(rows)}/{len(CLUB_ARTICLES)} clubs have a crest." +
        (f" Missing: {', '.join(missing)}" if missing else ""))
    log(f"Check {out / 'contact_sheet.png'} (all {len(CLUB_ARTICLES)} clubs) before presenting.")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
