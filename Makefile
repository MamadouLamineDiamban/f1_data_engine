# Raccourcis pour la pipeline. Tout passe par python -m src.pipeline.
PYTHON ?= python

.PHONY: install install-dev test lint pipeline offline rebuild clean dashboard dashboard-race

install:
	$(PYTHON) -m pip install -r requirements.txt

install-dev:
	$(PYTHON) -m pip install -r requirements-dev.txt

test:
	$(PYTHON) -m pytest

lint:
	$(PYTHON) -m ruff check .

# Toutes les etapes, en reutilisant les donnees brutes deja collectees
pipeline:
	$(PYTHON) -m src.pipeline

# Sans reseau : retraitement, export et notebook a partir de data/raw
offline:
	$(PYTHON) -m src.pipeline --clean --steps process,export,report

# Reconstruction complete depuis zero (retelecharge tout l'historique)
rebuild:
	$(PYTHON) -m src.pipeline --from-scratch

clean:
	$(PYTHON) -c "from src.pipeline import clean; clean()"

# Tableau de bord : exporte la course de demonstration (hors ligne) vers web/data/race.js,
# puis ouvrir web/index.html dans un navigateur
dashboard:
	$(PYTHON) -m src.dashboard.export

# Une vraie course via FastF1 (reseau requis) : make dashboard-race YEAR=2024 ROUND=1
dashboard-race:
	$(PYTHON) -m src.dashboard.export --year $(YEAR) --round $(ROUND)
