# Raccourcis pour la pipeline. Tout passe par python -m src.pipeline.
PYTHON ?= python

.PHONY: install install-dev test lint pipeline offline rebuild clean dashboard dashboard-race stats verify geo flags tracks3d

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
	$(PYTHON) -m src.pipeline --clean --steps process,export,stats,report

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

# Catalogue de statistiques depuis data/processed -> exports/stats/ et web/data/stats.js (ouvrir web/stats.html)
stats:
	$(PYTHON) -m src.stats.export_stats

# Fonds de carte de web/stats.html (terres du globe, tracés des circuits) -> web/data/geo.js. Demande le réseau.
geo:
	$(PYTHON) -m src.stats.export_geo

# Drapeaux des nationalités et des pays de web/stats.html -> web/data/flags.js. Demande le réseau.
flags:
	$(PYTHON) -m src.stats.export_flags

# Un vrai tour mesuré par circuit, pour la visite 3D de web/stats.html -> web/data/tracks3d.js.
# Demande le réseau (FastF1) et une heure environ la première fois.
tracks3d:
	$(PYTHON) -m src.stats.export_tracks3d

# Recoupe les statistiques calculees avec les chiffres officiels de reference (records, titres...)
verify:
	$(PYTHON) -m src.stats.verify
