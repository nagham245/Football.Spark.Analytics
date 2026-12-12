# Club crests (optional)

The dashboard shows a club's crest if an image file for it is in this folder, and otherwise a round
badge with the club's three-letter code in its traditional colours.

No crests are included in the repository: club crests are registered trademarks of the clubs and are
not covered by the StatsBomb Open Data licence or by this project's MIT licence.

To use real crests for your own local presentation:

1. Get each crest from a source whose terms allow your use (for example the club's own media/brand page).
2. Save it here as `<slug>.svg`, `<slug>.png` or `<slug>.webp`, where the slug is the team name in lower
   case, accents removed, non-letters replaced by `-`, exactly as the dashboard spells the team:
   `leicester-city.png`, `atletico-madrid.png`, `paris-saint-germain.svg`, `saint-etienne.png`,
   `rc-deportivo-la-coruna.png`, `olympique-de-marseille.png`.
3. Restart Streamlit. The image is read from disk and embedded, so no web request is made when the
   dashboard loads.

List every slug with:

```powershell
.\.venv\Scripts\python.exe -c "import sys; sys.path.insert(0, 'dashboard'); import clubs; print('\n'.join(clubs.slug(t) for t in clubs.CLUBS))"
```

Check that each file shows the right club before presenting: a wrong crest is worse than the badge.
