"""Club and league badges for the dashboard.

* League flags are simple national flags drawn as inline SVG (England, Spain, Italy, France):
  no image files and no network requests.
* Club badges: if a crest image file exists in dashboard/assets/crests/ (named by the team's slug,
  e.g. ``leicester-city.png`` or ``.svg``), it is shown. Otherwise a clean round badge is drawn with
  the club's three-letter code in its traditional colours. Club crests are trademarks of the clubs, so
  none are bundled with the repository; see dashboard/assets/crests/README.md for how to add them.
"""
from __future__ import annotations

import base64
import html
import re
import unicodedata
from functools import lru_cache
from pathlib import Path

CREST_DIR = Path(__file__).resolve().parent / "assets" / "crests"

LEAGUE_COUNTRY = {"Premier League": "England", "La Liga": "Spain", "Serie A": "Italy", "Ligue 1": "France"}

_FLAGS = {
    "England": "<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 30 20'><rect width='30' height='20' fill='#fff'/>"
               "<rect x='12.5' width='5' height='20' fill='#ce1124'/><rect y='7.5' width='30' height='5' fill='#ce1124'/></svg>",
    "Spain": "<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 30 20'><rect width='30' height='20' fill='#aa151b'/>"
             "<rect y='5' width='30' height='10' fill='#f1bf00'/></svg>",
    "Italy": "<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 30 20'><rect width='10' height='20' fill='#009246'/>"
             "<rect x='10' width='10' height='20' fill='#fff'/><rect x='20' width='10' height='20' fill='#ce2b37'/></svg>",
    "France": "<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 30 20'><rect width='10' height='20' fill='#0055a4'/>"
              "<rect x='10' width='10' height='20' fill='#fff'/><rect x='20' width='10' height='20' fill='#ef4135'/></svg>",
}

# team name (as in the StatsBomb matches file) -> (3-letter code, primary colour, secondary colour)
CLUBS: dict[str, tuple[str, str, str]] = {
    # Premier League
    "AFC Bournemouth": ("BOU", "#da291c", "#000000"), "Arsenal": ("ARS", "#ef0107", "#ffffff"),
    "Aston Villa": ("AVL", "#670e36", "#95bfe5"), "Chelsea": ("CHE", "#034694", "#ffffff"),
    "Crystal Palace": ("CRY", "#1b458f", "#c4122e"), "Everton": ("EVE", "#003399", "#ffffff"),
    "Leicester City": ("LEI", "#003090", "#fdbe11"), "Liverpool": ("LIV", "#c8102e", "#ffffff"),
    "Manchester City": ("MCI", "#6cabdd", "#1c2c5b"), "Manchester United": ("MUN", "#da291c", "#fbe122"),
    "Newcastle United": ("NEW", "#241f20", "#ffffff"), "Norwich City": ("NOR", "#fff200", "#00a650"),
    "Southampton": ("SOU", "#d71920", "#ffffff"), "Stoke City": ("STK", "#e03a3e", "#ffffff"),
    "Sunderland": ("SUN", "#eb172b", "#ffffff"), "Swansea City": ("SWA", "#ffffff", "#121212"),
    "Tottenham Hotspur": ("TOT", "#ffffff", "#132257"), "Watford": ("WAT", "#fbee23", "#ed2127"),
    "West Bromwich Albion": ("WBA", "#122f67", "#ffffff"), "West Ham United": ("WHU", "#7a263a", "#1bb1e7"),
    # La Liga
    "Athletic Club": ("ATH", "#ee2523", "#ffffff"), "Atlético Madrid": ("ATM", "#cb3524", "#272e61"),
    "Barcelona": ("BAR", "#a50044", "#004d98"), "Celta Vigo": ("CEL", "#8ac3ee", "#e5254e"),
    "Eibar": ("EIB", "#0a346f", "#a6192e"), "Espanyol": ("ESP", "#007fc8", "#ffffff"),
    "Getafe": ("GET", "#005999", "#ffffff"), "Granada": ("GRA", "#c8102e", "#ffffff"),
    "Las Palmas": ("LPA", "#ffe400", "#004a9f"), "Levante UD": ("LEV", "#b4053f", "#004d98"),
    "Málaga": ("MAL", "#0072ce", "#ffffff"), "RC Deportivo La Coruña": ("DEP", "#0067b1", "#ffffff"),
    "Rayo Vallecano": ("RAY", "#ffffff", "#e53027"), "Real Betis": ("BET", "#00954c", "#ffffff"),
    "Real Madrid": ("RMA", "#ffffff", "#febe10"), "Real Sociedad": ("RSO", "#0067b1", "#ffffff"),
    "Sevilla": ("SEV", "#ffffff", "#d81e05"), "Sporting Gijón": ("SPO", "#e1001a", "#ffffff"),
    "Valencia": ("VAL", "#ffffff", "#ee3524"), "Villarreal": ("VIL", "#ffe667", "#005187"),
    # Serie A
    "AC Milan": ("MIL", "#fb090b", "#000000"), "AS Roma": ("ROM", "#8e1f2f", "#f0bc42"),
    "Atalanta": ("ATA", "#1e71b8", "#000000"), "Bologna": ("BOL", "#a21c26", "#1a2f48"),
    "Carpi": ("CAR", "#e2001a", "#ffffff"), "Chievo": ("CHI", "#ffd700", "#0d2f6b"),
    "Empoli": ("EMP", "#00579c", "#ffffff"), "Fiorentina": ("FIO", "#482e92", "#ffffff"),
    "Frosinone": ("FRO", "#ffde00", "#004a99"), "Genoa": ("GEN", "#a51d36", "#002147"),
    "Hellas Verona": ("VER", "#ffd700", "#002f6c"), "Inter Milan": ("INT", "#0068a8", "#000000"),
    "Juventus": ("JUV", "#ffffff", "#000000"), "Lazio": ("LAZ", "#87d8f7", "#ffffff"),
    "Napoli": ("NAP", "#12a0d7", "#ffffff"), "Palermo": ("PAL", "#f4b5c6", "#000000"),
    "Sampdoria": ("SAM", "#1b5497", "#ffffff"), "Sassuolo": ("SAS", "#00a752", "#000000"),
    "Torino": ("TOR", "#8a1e03", "#ffffff"), "Udinese": ("UDI", "#ffffff", "#000000"),
    # Ligue 1
    "AS Monaco": ("MON", "#e51b22", "#ffffff"), "Angers": ("ANG", "#ffffff", "#000000"),
    "Bastia": ("BAS", "#0050a0", "#ffffff"), "Bordeaux": ("BOR", "#001c50", "#ffffff"),
    "Gazélec Ajaccio": ("GFC", "#e2001a", "#0052a5"), "Guingamp": ("GUI", "#e3001b", "#000000"),
    "Lille": ("LIL", "#e01e13", "#ffffff"), "Lorient": ("LOR", "#f58113", "#000000"),
    "Lyon": ("LYO", "#ffffff", "#da0812"), "Montpellier": ("MTP", "#f26522", "#001e5a"),
    "Nantes": ("NAN", "#fcd405", "#00843d"), "OGC Nice": ("NIC", "#c8102e", "#000000"),
    "Olympique de Marseille": ("OM", "#ffffff", "#2faee0"), "Paris Saint-Germain": ("PSG", "#004170", "#da291c"),
    "Rennes": ("REN", "#e13327", "#000000"), "Saint-Étienne": ("STE", "#009639", "#ffffff"),
    "Stade Malherbe Caen": ("CAE", "#004b9b", "#e2001a"), "Stade de Reims": ("REI", "#e30613", "#ffffff"),
    "Toulouse": ("TFC", "#5b2d82", "#ffffff"), "Troyes": ("TRO", "#0055a5", "#ffffff"),
}


def slug(name: str) -> str:
    s = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", "-", s.lower()).strip("-")


def _uri(svg: str) -> str:
    return "data:image/svg+xml;base64," + base64.b64encode(svg.encode("utf-8")).decode()


def code(name: str) -> str:
    if name in CLUBS:
        return CLUBS[name][0]
    words = [w for w in re.split(r"[\s\-]+", name) if w and w.upper() not in {"FC", "AFC", "AC", "AS", "CF", "SC", "UD", "RC"}]
    return "".join(w[0] for w in words[:3]).upper() or name[:3].upper()


def _luma(hex_color: str) -> float:
    h = hex_color.lstrip("#")
    r, g, b = (int(h[i:i + 2], 16) / 255 for i in (0, 2, 4))
    return 0.2126 * r + 0.7152 * g + 0.0722 * b


@lru_cache(maxsize=None)
def initials_badge(name: str) -> str:
    """Round badge with the club code in the club's colours (data URI, SVG)."""
    c, primary, secondary = CLUBS.get(name, (code(name), "#1c2d50", "#c4e538"))
    ink = "#0b1426" if _luma(primary) > 0.6 else "#ffffff"
    ring = secondary if secondary.lower() != primary.lower() else "#9fb0c8"
    size = 13 if len(c) <= 2 else 11
    svg = (f"<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 40 40'>"
           f"<circle cx='20' cy='20' r='18' fill='{primary}' stroke='{ring}' stroke-width='3'/>"
           f"<text x='20' y='24' text-anchor='middle' font-family='Segoe UI, Arial, sans-serif' font-weight='800' "
           f"font-size='{size}' fill='{ink}'>{html.escape(c)}</text></svg>")
    return _uri(svg)


@lru_cache(maxsize=None)
def crest_uri(name: str) -> str:
    """Local crest file if one has been added, otherwise the initials badge."""
    s = slug(name)
    for ext, mime in ((".svg", "image/svg+xml"), (".png", "image/png"), (".webp", "image/webp")):
        p = CREST_DIR / f"{s}{ext}"
        if p.exists():
            return f"data:{mime};base64," + base64.b64encode(p.read_bytes()).decode()
    return initials_badge(name)


def crest_img(name: str, size: int = 22) -> str:
    return (f'<img src="{crest_uri(name)}" alt="{html.escape(name)}" title="{html.escape(name)}" '
            f'style="width:{size}px;height:{size}px;vertical-align:middle;object-fit:contain">')


@lru_cache(maxsize=None)
def flag_uri(league: str) -> str | None:
    country = LEAGUE_COUNTRY.get(league)
    return _uri(_FLAGS[country]) if country else None


def flag_img(league: str, height: int = 14) -> str:
    uri = flag_uri(league)
    if not uri:
        return ""
    return (f'<img src="{uri}" alt="{html.escape(LEAGUE_COUNTRY[league])}" title="{html.escape(LEAGUE_COUNTRY[league])}" '
            f'style="height:{height}px;width:{int(height * 1.5)}px;vertical-align:middle;border-radius:2px;'
            f'box-shadow:0 0 0 1px rgba(255,255,255,0.25)">')
