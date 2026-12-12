"""Offline checks for scripts/fetch_crests.py (no network)."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "dashboard"))

import clubs  # noqa: E402
import fetch_crests as fc  # noqa: E402


def _claim(value, rank="normal", qualifiers=None):
    return {"rank": rank, "mainsnak": {"datavalue": {"value": value}}, "qualifiers": qualifiers or {}}


def test_every_club_has_an_article_and_league():
    assert set(fc.CLUB_ARTICLES) == set(clubs.CLUBS)
    for league, _ in fc.CLUB_ARTICLES.values():
        assert league in fc.COUNTRIES


def test_pick_logo_prefers_current_and_preferred():
    t = lambda y: [{"datavalue": {"value": {"time": f"+{y}-01-01T00:00:00Z"}}}]  # noqa: E731
    claims = {"P154": [
        _claim("old.svg", qualifiers={"P580": t(1990), "P582": t(2010)}),
        _claim("new.svg", qualifiers={"P580": t(2010)}),
        _claim("bad.svg", rank="deprecated"),
    ]}
    assert fc.pick_logo(claims) == "new.svg"
    claims["P154"].append(_claim("pref.svg", rank="preferred"))
    assert fc.pick_logo(claims) == "pref.svg"
    assert fc.pick_logo({}) is None


def test_football_club_check():
    club = {"P31": [_claim({"id": fc.FOOTBALL_CLUB})]}
    city = {"P31": [_claim({"id": "Q515"})]}
    assert fc.is_football_club(club)
    assert not fc.is_football_club(city)


# ------------------------------------------------------------ network retries ----
import io  # noqa: E402
import json  # noqa: E402
import socket  # noqa: E402
import ssl  # noqa: E402
import urllib.error  # noqa: E402
from email.message import Message  # noqa: E402

import pytest  # noqa: E402

PIL = pytest.importorskip("PIL")
from PIL import Image  # noqa: E402


def _http_error(code, retry_after=None):
    h = Message()
    if retry_after is not None:
        h["Retry-After"] = str(retry_after)
    return urllib.error.HTTPError("https://www.wikidata.org/w/api.php", code, "x", h, io.BytesIO(b""))


@pytest.fixture
def net(monkeypatch):
    """Replace the socket call with a scripted sequence and record the waits."""
    state = {"script": [], "calls": 0, "waits": []}

    def fake_open(url):
        state["calls"] += 1
        step = state["script"].pop(0)
        if isinstance(step, BaseException):
            raise step
        return step

    monkeypatch.setattr(fc, "_open", fake_open)
    monkeypatch.setattr(fc, "_sleep", lambda s: state["waits"].append(s))
    monkeypatch.setitem(fc.NET, "retries", 4)
    monkeypatch.setitem(fc.NET, "backoff", 1.0)
    monkeypatch.setitem(fc.NET, "max_wait", 60.0)
    return state


@pytest.mark.parametrize("transient", [
    TimeoutError("timed out"),
    socket.timeout("timed out"),
    urllib.error.URLError(TimeoutError(10060, "WinError 10060")),
    ConnectionResetError("reset"),
    _http_error(500), _http_error(502), _http_error(503), _http_error(504), _http_error(429),
])
def test_transient_errors_are_retried(net, transient):
    net["script"] = [transient, b'{"ok": 1}']
    assert fc.get_json("https://www.wikidata.org/w/api.php", {}) == {"ok": 1}
    assert net["calls"] == 2 and len(net["waits"]) == 1


@pytest.mark.parametrize("code", [400, 403, 404, 410])
def test_permanent_4xx_is_not_retried(net, code):
    net["script"] = [_http_error(code), b"{}"]
    with pytest.raises(fc.PermanentHTTPError) as e:
        fc.get_bytes("https://upload.wikimedia.org/x.png")
    assert e.value.code == code and net["calls"] == 1 and net["waits"] == []


def test_certificate_errors_are_not_retried(net):
    net["script"] = [urllib.error.URLError(ssl.SSLCertVerificationError("bad cert"))]
    with pytest.raises(fc.FetchError):
        fc.get_bytes("https://upload.wikimedia.org/x.png")
    assert net["calls"] == 1


def test_gives_up_after_the_configured_attempts(net):
    net["script"] = [TimeoutError("timed out")] * 4
    with pytest.raises(fc.FetchError, match="gave up after 4 attempts"):
        fc.get_bytes("https://upload.wikimedia.org/x.png")
    assert net["calls"] == 4 and len(net["waits"]) == 3


def test_get_bytes_retries_too(net):
    net["script"] = [_http_error(503), ConnectionResetError(), b"PNGDATA"]
    assert fc.get_bytes("https://upload.wikimedia.org/x.png") == b"PNGDATA"
    assert net["calls"] == 3


def test_backoff_grows_with_jitter_and_is_capped(monkeypatch):
    monkeypatch.setitem(fc.NET, "backoff", 2.0)
    monkeypatch.setitem(fc.NET, "max_wait", 20.0)
    fc.random.seed(1)
    for attempt, low in [(1, 2), (2, 4), (3, 8)]:
        d = fc.backoff_delay(attempt)
        assert low <= d <= low + 2.0
    assert fc.backoff_delay(10) == 20.0
    assert fc.backoff_delay(1, retry_after=7) >= 7
    assert fc.backoff_delay(1, retry_after=999) == 20.0


def test_retry_after_is_honoured(net):
    net["script"] = [_http_error(429, retry_after=5), b"{}"]
    fc.get_json("https://www.wikidata.org/w/api.php", {})
    assert 5 <= net["waits"][0] <= 6


def test_non_json_answer_is_an_error(net):
    net["script"] = [b"<html>blocked</html>"]
    with pytest.raises(fc.FetchError, match="not JSON"):
        fc.get_json("https://www.wikidata.org/w/api.php", {})


# --------------------------------------------------------- run, resume, failures ----

def _png(color=(200, 30, 30)):
    buf = io.BytesIO()
    Image.new("RGBA", (300, 300), color).save(buf, "PNG")
    return buf.getvalue()


def _club_claims(country):
    return {"P31": [_claim({"id": fc.FOOTBALL_CLUB})], "P17": [_claim({"id": country})],
            "P154": [_claim("Crest.svg")]}


@pytest.fixture
def offline(monkeypatch):
    """Fake Wikidata/Commons answers per club; anything unexpected fails the test."""
    calls = {"resolve": []}
    country = {lg: sorted(c)[0] for lg, c in fc.COUNTRIES.items()}
    behaviour = {}  # team -> "ok" | "net" | "not_club" | "no_licence" | "bad_image"

    def resolve(article):
        team = next(t for t, (_, art) in fc.CLUB_ARTICLES.items() if art == article)
        calls["resolve"].append(team)
        how = behaviour.get(team, "ok")
        if how == "net":
            raise fc.FetchError("gave up after 5 attempts: TimeoutError: timed out")
        claims = _club_claims(country[fc.CLUB_ARTICLES[team][0]])
        if how == "not_club":
            claims["P31"] = [_claim({"id": "Q515"})]
        calls["current"] = how
        return f"Q{len(calls['resolve'])}", claims

    def file_info(name, width):
        lic = "" if calls["current"] == "no_licence" else "CC BY-SA 4.0"
        return {"thumb": "https://upload.wikimedia.org/c.png", "page": "https://commons.wikimedia.org/wiki/File:C",
                "license": lic, "license_url": "", "artist": "Someone", "credit": "", "usage_terms": "",
                "non_free": ""}

    def get_bytes(url):
        return b"<html>error</html>" if calls["current"] == "bad_image" else _png()

    monkeypatch.setattr(fc, "resolve", resolve)
    monkeypatch.setattr(fc, "file_info", file_info)
    monkeypatch.setattr(fc, "get_bytes", get_bytes)
    monkeypatch.setattr(fc, "_sleep", lambda s: None)
    return calls, behaviour


def _run(tmp_path, *teams, extra=()):
    return fc.main(["--out", str(tmp_path), "--no-preflight", *extra, "--only", *teams])


def test_one_failure_does_not_stop_the_run(tmp_path, offline, capsys):
    calls, behaviour = offline
    behaviour.update({"Barcelona": "net", "Juventus": "not_club", "Lyon": "no_licence", "Arsenal": "bad_image"})
    code = _run(tmp_path, "Leicester City", "Barcelona", "Juventus", "Lyon", "Arsenal", "AS Roma")
    assert code == 1  # network failures make the exit code non-zero so a re-run is obvious
    rows = {r["team"]: r for r in json.loads((tmp_path / "crests.json").read_text(encoding="utf-8"))}
    assert set(rows) == {"Leicester City", "AS Roma"}
    assert (tmp_path / "leicester-city.png").exists() and (tmp_path / "as-roma.png").exists()
    for slug in ("barcelona", "juventus", "lyon", "arsenal"):
        assert not (tmp_path / f"{slug}.png").exists()  # nothing unverified is kept
    att = (tmp_path / "ATTRIBUTION.md").read_text(encoding="utf-8")
    assert "Juventus" in att and "Barcelona" in att and "re-run" in att
    out = capsys.readouterr().out
    assert "/6] Barcelona: checking" in out and "FAILED" in out and "skip" in out
    with Image.open(tmp_path / "leicester-city.png") as im:
        assert max(im.size) <= 128


def test_rerun_resumes_and_only_retries_what_failed(tmp_path, offline, capsys):
    calls, behaviour = offline
    behaviour["Barcelona"] = "net"
    _run(tmp_path, "Leicester City", "Barcelona")
    before = (tmp_path / "leicester-city.png").stat().st_mtime_ns
    calls["resolve"].clear()
    behaviour.clear()
    assert _run(tmp_path, "Leicester City", "Barcelona") == 0
    assert calls["resolve"] == ["Barcelona"]  # Leicester was not fetched again
    assert (tmp_path / "leicester-city.png").stat().st_mtime_ns == before
    assert "already downloaded, kept" in capsys.readouterr().out
    rows = json.loads((tmp_path / "crests.json").read_text(encoding="utf-8"))
    assert [r["team"] for r in rows] == ["Leicester City", "Barcelona"]


def test_damaged_or_unattributed_files_are_fetched_again(tmp_path, offline):
    calls, _ = offline
    _run(tmp_path, "Leicester City")
    (tmp_path / "leicester-city.png").write_bytes(b"\x89PNG\r\n\x1a\ntruncated")
    (tmp_path / "barcelona.png").write_bytes(_png())  # on disk but not in crests.json
    calls["resolve"].clear()
    _run(tmp_path, "Leicester City", "Barcelona")
    assert calls["resolve"] == ["Leicester City", "Barcelona"]
    assert fc.valid_image(tmp_path / "leicester-city.png")


def test_force_rechecks_and_drops_a_crest_that_now_fails(tmp_path, offline):
    calls, behaviour = offline
    _run(tmp_path, "Juventus")
    behaviour["Juventus"] = "not_club"
    _run(tmp_path, "Juventus", extra=["--force"])
    assert not (tmp_path / "juventus.png").exists()
    assert json.loads((tmp_path / "crests.json").read_text(encoding="utf-8")) == []


def test_network_failure_keeps_an_earlier_verified_crest(tmp_path, offline):
    calls, behaviour = offline
    _run(tmp_path, "Juventus")
    behaviour["Juventus"] = "net"
    assert _run(tmp_path, "Juventus", extra=["--force"]) == 1
    assert (tmp_path / "juventus.png").exists()
    assert [r["team"] for r in json.loads((tmp_path / "crests.json").read_text(encoding="utf-8"))] == ["Juventus"]


def test_unreachable_api_stops_early_with_hints(tmp_path, monkeypatch, capsys):
    def down(url, params):
        raise fc.FetchError("gave up after 5 attempts: URLError: [WinError 10060]")
    monkeypatch.setattr(fc, "get_json", down)
    assert fc.main(["--out", str(tmp_path), "--only", "Leicester City"]) == 3
    assert "--ipv4" in capsys.readouterr().out
    assert not (tmp_path / "crests.json").exists()


def test_unknown_team_name_is_rejected(tmp_path):
    assert fc.main(["--out", str(tmp_path), "--no-preflight", "--only", "Leicester"]) == 2
