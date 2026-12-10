# f1_data_engine

Pipeline de données sur la Formule 1, de 1950 à 2025 : collecte, nettoyage, export pour Power BI, analyses statistiques dans un notebook, et analyse de télémétrie.

## Ce que le projet produit

- **Historique complet** des courses de 1950 à 2025 (résultats, pilotes, constructeurs, circuits, arrêts au stand), récupéré depuis l'API Jolpica (miroir de l'API Ergast).
- **Données modernes** récupérées avec la bibliothèque [FastF1](https://github.com/theOehrly/Fast-F1) : résultats, arrêts au stand et télémétrie.
- **Un export tabulaire** pour Power BI, qui regroupe les résultats par pilote, constructeur et course, avec notamment un classement Elo des pilotes.
- **Un notebook d'analyse** de 21 sections : records, efficacité rapportée à l'époque, dominance des constructeurs, circuits, tendances de fiabilité, météo, stratégies d'arrêts au stand, évolution de la sécurité, classement Elo et analyse de télémétrie.

Le jeu de données couvre 1 149 courses et 817 pilotes distincts.

## Structure

```
src/
├── config.py                   # chemins et URL de l'API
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
    └── generate_statistical_report.py  # génère le notebook d'analyse
notebooks/                      # notebooks d'ingestion, de traitement et d'analyse
tests/                          # tests pytest et jeu de données réduit (tests/fixtures/raw)
execute_and_save_notebook.py    # exécute le notebook d'analyse et enregistre les sorties
```

Il n'y a pas de point d'entrée unique : chaque script se lance depuis la racine du projet, par exemple `python -m src.data.export_for_powerbi`.

## Installation

```bash
python -m venv .venv
source .venv/bin/activate        # Windows : .venv\Scripts\activate
pip install -r requirements.txt
```

## Tests

```bash
pip install -r requirements-dev.txt
pytest
```

Les tests lancent `process_drivers`, `process_circuits` et `process_results` sur un jeu de données réduit versionné dans `tests/fixtures/raw` (deux courses, 1950 et 2023, au format brut de Jolpica). Chaque table est validée par un schéma pandera (`src/data/schemas.py`) avant l'écriture du Parquet : si un contrôle échoue, aucun fichier n'est écrit.

## Données et cache

Les données brutes, traitées et exportées ne sont pas versionnées (dossiers `data/`, `cache/` et `exports/` dans `.gitignore`). Elles se régénèrent avec les scripts de `src/data/`. Le cache FastF1 est stocké dans `cache/` pour éviter de retélécharger les sessions déjà chargées.

## Limites connues

- Les tests ne couvrent que la couche de traitement (drivers, circuits, résultats). Les valeurs du jeu réduit sont simplifiées et ne font pas référence historique.
- Certaines fonctions d'analyse de télémétrie dépendent de la disponibilité des sessions dans FastF1.

## Licence

MIT. Voir [LICENSE](LICENSE).
