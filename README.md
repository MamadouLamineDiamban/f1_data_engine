# f1_data_engine

[![CI](https://github.com/MamadouLamineDiamban/f1_data_engine/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/MamadouLamineDiamban/f1_data_engine/actions/workflows/ci.yml)
![Python 3.12+](https://img.shields.io/badge/python-3.12%2B-blue)
[![Licence MIT](https://img.shields.io/badge/licence-MIT-green)](LICENSE)

Toute la Formule 1, de 1950 à 2026 : une pipeline Python qui collecte, nettoie et vérifie les données, et **JAMBAR F1**, le site qui les fait parler.

### [Ouvrir JAMBAR F1](https://raw.githack.com/MamadouLamineDiamban/f1_data_engine/master/web/stats.html)

![JAMBAR F1 : vue d'ensemble, fiches, circuit en 3D, records, duel](docs/jambar_f1.gif)

| 77 saisons | 1 172 Grands Prix | 793 pilotes | 78 circuits | 83 records | 73 tests |
|:-:|:-:|:-:|:-:|:-:|:-:|

## Le site

- **Vue d'ensemble** : classement, globe des circuits à faire tourner et saisons, liés entre eux. Un clic sur un pilote, une écurie ou un circuit filtre toute la page.
- **Fiches** : chaque pilote, écurie, circuit et saison, et un duel entre deux pilotes.
- **Circuits en 3D** : 26 circuits à parcourir sur un vrai tour mesuré sur la voiture (vitesse, freinages, rapports, relief).
- **Records** : 83 records, chacun avec ses dix premiers.
- **Le copilote** : on pose sa question en français, la réponse est calculée sur les données du site.

C'est une page statique, sans serveur : `web/stats.html`.

## Démarrer

Python 3.12 ou plus récent.

```bash
pip install -r requirements.txt
python -m src.pipeline        # collecte, nettoyage, exports, statistiques
```

Puis ouvrir `web/stats.html` dans un navigateur. Le dépôt contient déjà les données du site : la pipeline ne sert qu'à les reconstruire.

## La pipeline

| Étape | Ce qu'elle fait | Sortie |
|---|---|---|
| `ingest` | télécharge l'historique (API Jolpica) et les arrêts au stand | `data/raw/` |
| `process` | nettoie, valide chaque table (pandera), écrit en Parquet | `data/processed/` |
| `export` | jeu consolidé pour Power BI, avec classement Elo | `exports/` |
| `stats` | calcule le catalogue de statistiques | `exports/stats/`, `web/data/` |
| `report` | exécute le notebook d'analyse | `exports/` |

```bash
python -m src.pipeline --from-scratch                                # tout retélécharger
python -m src.pipeline --clean --steps process,export,stats,report   # sans réseau
make test lint                                                       # tests et lint
```

Autres commandes dans le `Makefile` : `stats`, `verify`, `geo`, `flags`, `tracks3d`, `dashboard`.

## Des chiffres vérifiés

Les statistiques sont recoupées avec les références officielles : 264 contrôles conformes sur 268, les 4 autres à deux départs près. Le détail est dans [docs/stats_verification.md](docs/stats_verification.md), le catalogue et les définitions dans [docs/statistiques.md](docs/statistiques.md).

Les tests tournent sans réseau, sur un jeu réduit, à chaque push (GitHub Actions, Python 3.12 et 3.13).

## Aussi dans le dépôt

- `web/index.html` : tableau de bord d'une course (écarts, pneus, arrêts au stand).
- `notebooks/f1_statistical_analysis.ipynb` : analyse statistique en 21 sections.
- `src/features/telemetry.py` : comparaison de tours entre deux pilotes.

## Organisation

```
src/
├── pipeline.py     point d'entrée unique
├── data/           collecte, nettoyage, schémas, export Power BI
├── stats/          catalogue de statistiques, vérification, exports du site
├── dashboard/      tableau de bord d'une course
└── features/       télémétrie
web/                le site (stats.html) et ses données (data/)
tests/              tests pytest et jeu de données réduit
docs/               vérification des chiffres, détail des statistiques
```

## Sources

- Résultats : [API Jolpica](https://github.com/jolpica/jolpica-f1), qui prolonge Ergast.
- Tours mesurés et télémétrie : [FastF1](https://github.com/theOehrly/Fast-F1).
- Tracés des circuits : [bacinger/f1-circuits](https://github.com/bacinger/f1-circuits) (MIT). Fond de carte : Natural Earth (domaine public).
- Drapeaux : [country-flag-icons](https://github.com/catamphetamine/country-flag-icons) (MIT). Photos des pilotes : Wikimedia Commons, chargées par le navigateur et créditées sur chaque fiche.

## Limites connues

- La 3D couvre les circuits courus en 2021 et 2022, seules saisons dont les mesures sont en accès libre.
- Les meilleurs tours ne sont comptés que depuis 2004, les qualifications depuis 2003, les arrêts au stand depuis 2012.
- Les tests ne couvrent pas la collecte, qui dépend des API.

## Licence

MIT. Voir [LICENSE](LICENSE).
