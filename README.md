# f1_data_engine

[![CI](https://github.com/MamadouLamineDiamban/f1_data_engine/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/MamadouLamineDiamban/f1_data_engine/actions/workflows/ci.yml)

Pipeline de données sur la Formule 1, de 1950 à 2025 : collecte, nettoyage, export pour Power BI, analyses statistiques dans un notebook, et analyse de télémétrie.

## Ce que le projet produit

- **Historique complet** des courses de 1950 à 2025 (résultats, pilotes, constructeurs, circuits, arrêts au stand), récupéré depuis l'API Jolpica (miroir de l'API Ergast).
- **Données modernes** récupérées avec la bibliothèque [FastF1](https://github.com/theOehrly/Fast-F1) : résultats, arrêts au stand et télémétrie.
- **Un export tabulaire** pour Power BI, qui regroupe les résultats par pilote, constructeur et course, avec notamment un classement Elo des pilotes.
- **Un notebook d'analyse de référence** de 21 sections : records, efficacité rapportée à l'époque, dominance des constructeurs, circuits, tendances de fiabilité, météo, stratégies d'arrêts au stand, évolution de la sécurité, classement Elo et analyse de télémétrie.

Le jeu de données couvre 1 149 courses et 817 pilotes distincts.

## Structure

```
src/
├── config.py                   # chemins et URL de l'API (aucun effet de bord à l'import)
├── pipeline.py                 # point d'entrée unique : ingest, process, export, report
├── data/
│   ├── get_historical_data.py  # historique via Jolpica
│   ├── get_modern_data.py      # données récentes via FastF1
│   ├── ingest_pitstops.py      # arrêts au stand (2012 à aujourd'hui)
│   ├── process_f1_data.py      # nettoyage et format Parquet
│   ├── schemas.py              # schémas pandera des tables traitées
│   └── export_for_powerbi.py   # export tabulaire et Elo
├── features/
│   └── telemetry.py            # comparaison de tours pilote contre pilote (FastF1)
└── stats/
    ├── generate_statistical_report.py  # génère le notebook d'analyse
    └── run_report.py                   # exécute le notebook et enregistre ses sorties dans exports/
notebooks/
└── f1_statistical_analysis.ipynb  # notebook de référence, versionné sans sorties
tests/                          # tests pytest et jeu de données réduit (tests/fixtures/raw)
Makefile                        # raccourcis vers src.pipeline
```

## Lancer la pipeline

Tout passe par un seul point d'entrée, à lancer depuis la racine du projet :

```bash
python -m src.pipeline                   # toutes les étapes, en réutilisant data/raw
python -m src.pipeline --from-scratch    # efface data/ (brut compris), cache/ et exports/, puis retélécharge tout
python -m src.pipeline --clean --steps process,export,report   # sans réseau, à partir de data/raw
```

| Étape | Ce qu'elle fait | Sortie |
|---|---|---|
| `ingest` | historique Jolpica (référentiels, résultats, classements) et arrêts au stand | `data/raw/` |
| `process` | nettoyage, validation pandera, Parquet | `data/processed/` |
| `export` | jeu consolidé pour Power BI, avec Elo et durée moyenne des arrêts | `exports/f1_master_dataset.csv` |
| `report` | régénère puis exécute le notebook d'analyse | `exports/f1_statistical_analysis.ipynb` |

Les étapes s'exécutent toujours dans cet ordre, quel que soit l'ordre donné à `--steps`. Avec `make` : `make pipeline`, `make offline`, `make rebuild`, `make test`, `make lint`, `make clean`.

Une reconstruction complète retélécharge environ 75 saisons depuis Jolpica, avec des pauses entre les requêtes pour respecter la limite de l'API : compter plusieurs dizaines de minutes.

## Installation

Python 3.12 ou plus récent (testé en CI avec 3.12 et 3.13 ; les versions épinglées, numpy 2.5 notamment, ne s'installent pas sous 3.11).

```bash
python -m venv .venv
source .venv/bin/activate        # Windows : .venv\Scripts\activate
pip install -r requirements.txt
```

Les versions des dépendances sont épinglées dans `requirements.txt` : ce sont celles avec lesquelles les tests passent.

## Tests

```bash
pip install -r requirements-dev.txt
pytest
```

Lint : `make lint` (ruff, configuré dans `ruff.toml`).

L'intégration continue (GitHub Actions, `.github/workflows/ci.yml`) lance le lint et les tests à chaque push et à chaque pull request, sous Python 3.12 et 3.13. Les tests n'ont pas besoin du réseau : ils tournent sur le jeu réduit de `tests/fixtures`.

Les tests lancent la couche de traitement (`process_drivers`, `process_circuits`, `process_results`) puis les étapes `process` et `export` de la pipeline de bout en bout, sur un jeu de données réduit versionné dans `tests/fixtures/raw` (deux courses, 1950 et 2023, au format brut de Jolpica). Chaque table est validée par un schéma pandera (`src/data/schemas.py`) avant l'écriture du Parquet : si un contrôle échoue, aucun fichier n'est écrit.

## Notebook d'analyse

`notebooks/f1_statistical_analysis.ipynb` est le seul notebook du projet. Il est produit par `src/stats/generate_statistical_report.py` : pour le modifier, éditer ce script puis lancer `python -m src.stats.generate_statistical_report`. Il est versionné sans sorties ; la version exécutée, avec ses graphiques, est écrite dans `exports/` par l'étape `report`.

## Données et cache

Les données brutes, traitées et exportées ne sont pas versionnées (dossiers `data/`, `cache/` et `exports/` dans `.gitignore`). Elles se régénèrent avec `python -m src.pipeline`. Le cache FastF1 est stocké dans `cache/` pour éviter de retélécharger les sessions déjà chargées.

## Limites connues

- Les tests ne couvrent ni l'ingestion (API Jolpica) ni l'étape `report`. Les valeurs du jeu réduit sont simplifiées et ne font pas référence historique.
- Certaines fonctions d'analyse de télémétrie dépendent de la disponibilité des sessions dans FastF1.

## Licence

MIT. Voir [LICENSE](LICENSE).
