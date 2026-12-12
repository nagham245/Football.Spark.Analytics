LEAGUES ?= PL
PY ?= python

.PHONY: run download bronze silver gold model roles test dashboard notebook baseline
run: download bronze silver gold model roles
download: ; $(PY) scripts/download_statsbomb.py --leagues $(LEAGUES)
bronze:   ; $(PY) src/bronze.py --leagues $(LEAGUES)
silver:   ; $(PY) src/clean.py --leagues $(LEAGUES)
gold:     ; $(PY) src/analytics.py --leagues $(LEAGUES)
model:    ; $(PY) src/xg_model.py --leagues $(LEAGUES)
roles:    ; $(PY) src/player_roles.py --leagues $(LEAGUES)
test:     ; $(PY) -m pytest -q
dashboard: ; streamlit run dashboard/app.py
notebook: ; jupyter nbconvert --to notebook --execute --inplace notebooks/02_eda.ipynb
# Original authors' 4-stage pipeline (La Liga via statsbombpy), kept for reference
baseline:
	$(PY) src/ingestion.py --output-path ./output/events
	$(PY) src/transformations.py --events-path ./output/events --matches-path ./output/matches
	$(PY) src/streaming.py --events-path ./output/events
	$(PY) src/ml_pipeline.py --events-path ./output/events
