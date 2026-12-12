#!/bin/bash
# Full pipeline on macOS/Linux (Windows: scripts/run_windows.ps1).
#   ./run.sh               # Premier League (default)
#   ./run.sh PL LL SA L1   # all four leagues
set -euo pipefail
PY=${PYTHON:-$(command -v python3 || command -v python)}
LEAGUES=(PL)
[ $# -gt 0 ] && LEAGUES=("$@")
"$PY" scripts/download_statsbomb.py --leagues "${LEAGUES[@]}"
"$PY" src/bronze.py --leagues "${LEAGUES[@]}"
"$PY" src/clean.py --leagues "${LEAGUES[@]}"
"$PY" src/analytics.py --leagues "${LEAGUES[@]}"
"$PY" src/xg_model.py --leagues "${LEAGUES[@]}"
"$PY" src/player_roles.py --leagues "${LEAGUES[@]}"
echo "Done. Dashboard: streamlit run dashboard/app.py"
