# Club crests

The dashboard shows a club's crest wherever a club appears (league standings, champion cards,
head-to-head, Match Center and scouting cards) when an image for it is in this folder. Clubs with no
image keep the round badge with the club's three-letter code in its colours.

## Getting the genuine crests

Run once, on a machine with internet access:

```powershell
.\.venv\Scripts\python.exe scripts\fetch_crests.py
```

It prints one line per club (`[12/80] Leicester City: checking ...` then `ok`, `skip` or `FAILED`).
Timeouts, dropped connections, HTTP 429 and HTTP 5xx are retried with exponential backoff; other HTTP
4xx errors are not. A club that still fails is listed and the run carries on. Progress is saved after
every club, so running the script again keeps the crests already downloaded and only retries the rest
(`--force` checks every club again).

If requests time out (`WinError 10060`) although the sites open in PowerShell or a browser, try:

```powershell
.\.venv\Scripts\python.exe scripts\fetch_crests.py --ipv4 --timeout 60
.\.venv\Scripts\python.exe scripts\fetch_crests.py --proxy http://your-proxy:8080   # only if your network uses one
```

`--ipv4` helps when the PC has an IPv6 address but no working IPv6 route, which Python tries first.
At the start the script makes one test request to each site and stops with these hints if it can't connect.

For each of the 80 clubs in the 2015/16 data the script:

1. maps the club to its English Wikipedia article (a fixed, hand-checked list in the script) and reads
   the matching Wikidata item;
2. checks that the item is a football club (or that the article has a football club infobox) in the
   league's country, so a namesake is never used;
3. takes the crest from the first source that has one:
   - the item's *logo image* (P154) on Wikimedia Commons, when it is freely licensed;
   - otherwise the crest in the `{{Infobox football club}}` of that same Wikipedia article. These are
     usually non-free logos and are recorded as such. `--free-only` turns this step off;
4. checks that the download is a real image and saves it as `<slug>.png`, trimmed and centred on a
   transparent 128 x 128 square so every crest has the same size (aspect ratio kept).

Crests from earlier runs are kept and resized to the same square without downloading them again.

It also writes `ATTRIBUTION.md` (club, file, licence, author, source link for every crest),
`crests.json` (the same as data) and `contact_sheet.png` (all 80 clubs with their names, and MISSING
for any club without a crest). Look at
the contact sheet before presenting: if any crest is wrong, delete that file and the club falls back
to the initials badge.

Clubs that fail a check are listed at the end of `ATTRIBUTION.md` and keep the initials badge.

## Notes

- The dashboard reads these files from disk and embeds them, so it makes no web request when it loads
  and works offline.
- Wikidata lists the club's current logo, which can differ from the badge used in 2015/16.
- **Trademarks:** club crests are trademarks, and most are copyrighted logos of their clubs. They are used
  here only to identify the clubs in a non-commercial academic project, which implies no endorsement or
  affiliation. Files marked non-free in `ATTRIBUTION.md` are not freely licensed and should not be reused
  outside this project. This repository is public, so committing these files publishes them.
- Files can also be added by hand as `<slug>.svg`, `<slug>.png` or `<slug>.webp`. List the slugs with:

```powershell
.\.venv\Scripts\python.exe -c "import sys; sys.path.insert(0, 'dashboard'); import clubs; print('\n'.join(clubs.slug(t) for t in clubs.CLUBS))"
```
