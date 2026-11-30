# Orquestrador do pipeline probabilístico sobre eventos Nostr.
# Todos os scripts são invocados via `python -m` para garantir resolução
# consistente de pacotes internos sob `src/`.

PYTHON := .venv/bin/python
PIP := .venv/bin/pip

.PHONY: dirs setup nip11 collect backfill verify wot enrich preprocess model all clean

dirs:
	mkdir -p data/raw/nip11 data/interim data/processed report/figures logs

setup: dirs
	python3 -m venv .venv
	$(PIP) install --upgrade pip
	$(PIP) install -r requirements.txt
	$(PYTHON) -m ipykernel install --user --name=nostr-prob-inf

nip11:
	$(PYTHON) -m src.collect.fetch_nip11 --config config/relays.yaml

collect:
	$(PYTHON) -m src.collect.stream_events --config config/relays.yaml

backfill:
	$(PYTHON) -m src.collect.backfill_curated --config config/relays.yaml --per-relay 1200 --lookback-hours 168

verify:
	$(PYTHON) -m src.collect.verify_sightings --config config/relays.yaml --batch-size 100 --timeout 8

wot:
	$(PYTHON) -m src.collect.build_wot --config config/relays.yaml --batch-size 150 --timeout 8

enrich:
	$(PYTHON) -m src.collect.enrich_events --config config/relays.yaml --timeout 5

preprocess:
	$(PYTHON) -m src.preprocess.build_dataset --config config/relays.yaml --min-age-hours 6

model:
	$(PYTHON) -m src.modeling.structure --config config/relays.yaml --hc-max-indegree 4 --pc-alpha 0.001 --pc-max-cond-vars 3 --pc-variant parallel --n-jobs -1
	$(PYTHON) -m src.modeling.inference --config config/relays.yaml
	$(PYTHON) -m src.modeling.explain --config config/relays.yaml

all: nip11 verify wot enrich preprocess model

clean:
	find src -name "__pycache__" -type d -exec rm -rf {} +