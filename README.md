# f1_data_engine

[![CI](https://github.com/MamadouLamineDiamban/f1_data_engine/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/MamadouLamineDiamban/f1_data_engine/actions/workflows/ci.yml)

Pipeline de données sur la Formule 1, de 1950 à 2025 : collecte, nettoyage, export pour Power BI, analyses statistiques dans un notebook, et analyse de télémétrie.

## Ce que le projet produit

- **Historique complet** des courses de 1950 à 2025 (résultats, pilotes, constructeurs, circuits, arrêts au stand), récupéré depuis l'API Jolpica (miroir de l'API Ergast).
- **Données modernes** récupérées avec la bibliothèque [FastF1](https://github.com/theOehrly/Fast-F1) : résultats, arrêts au stand et télémétrie.
- **Un export tabulaire** pour Power BI, qui regroupe les résultats par pilote, constructeur et course, avec notamment un classement Elo des pilotes.
- **Un tableau de bord web** qui répond à trois questions sur une course : comment les écarts ont évolué (avec un replay animé), quelles stratégies de pneus ont été choisies, quelle équipe a été la plus rapide aux stands.
- **Un notebook d'analyse de référence** de 21 sections : records, efficacité rapportée à l'époque, dominance des constructeurs, circuits, tendances de fiabilité, météo, stratégies d'arrêts au stand, évolution de la sécurité, classement Elo et analyse de télémétrie.

Le jeu de données couvre 1 149 courses et 817 pilotes distincts.

## Tableau de bord

![Démonstration du tableau de bord : replay de la course, stratégies de pneus, arrêts au stand](docs/dashboard_demo.gif)

Une page web statique, sans serveur ni dépendance : ouvrez `web/index.html` dans un navigateur. Elle lit la course dans `web/data/race.js`, produit par la pipeline Python.

```bash
python -m src.dashboard.export                         # course de démonstration (hors ligne), déjà fournie dans le dépôt
python -m src.dashboard.export --year 2024 --round 1   # vraie course, via FastF1 (réseau requis)
```

Ou `make dashboard` et `make dashboard-race YEAR=2024 ROUND=1`.

| Vue | Question | Ce qu'on y voit |
|---|---|---|
| Écarts | Comment les écarts ont-ils évolué au fil de la course ? | tour de chronométrage qui se reclasse tour par tour, courbes d'écart au leader, replay |
| Pneus | Quelles stratégies de pneus ont été choisies ? | un relais par capsule, rythme médian de chaque relais, meilleur relais par gomme |
| Arrêts | Quelle équipe a été la plus rapide aux stands ? | passage le plus court, chaque arrêt par équipe, tours des arrêts, et la saison si `data/processed` contient les Parquet de la pipeline |

La course de démonstration est synthétique (pilotes et équipes fictifs, générés par `src/dashboard/data.py`) : elle sert quand le réseau est coupé et dans les tests. Les calculs (écarts, relais, arrêts) sont en Python dans `src/dashboard/data.py` et testés ; la page ne fait que les afficher.

## Statistiques

![JAMBAR F1 : des graphiques liés, un clic sur l'un filtre tous les autres et ouvre son détail](docs/stats_records.png)

`web/stats.html` est JAMBAR F1, l'explorateur interactif des statistiques, de 1950 à la dernière saison collectée. Fond bleu nuit, accent bleu Alpine, or pâle pour les records, couleurs d'écurie vives, polices Michroma et Saira ; un panneau « Réglages » laisse choisir le thème (sombre, clair, automatique), l'ambiance du fond (nuit bleue, graphite, brun chaud, noir profond), la couleur d'accent (bleu Alpine par défaut, rouge F1, orange McLaren, turquoise Mercedes, vert Aston Martin, bleu Red Bull, cinq teintes sobres ou une couleur libre), des couleurs d'écurie vives ou adoucies, un texte plus contrasté et l'arrêt des animations, le tout mémorisé dans le navigateur. La tête de page est un tableau de bord : sept chiffres (victoires, podiums, poles, points, départs, meilleurs tours, abandons) affichés d'emblée et recalculés à chaque filtre, un clic sur l'un d'eux en fait le sujet de la page, sans menu à ouvrir ; les 27 chiffres de la sélection se lisent d'un coup en bas de page, rangés en cinq familles (palmarès, départ, arrivée, fiabilité, diversité), avec le choix total ou par départ, filets d'un pixel, aucun dégradé ni carte encadrée : chaque graphique est posé à même la page sous un titre qui dit ce qu'il montre (« Lewis Hamilton en tête : 106 victoires, devant Michael Schumacher »). Ce titre suit les filtres : une ligne d'accent rappelle la sélection qui pèse sur le graphique (« De 2000 à 2010, Ferrari ») et la phrase parle de l'élément choisi. Sous le grand chiffre, une bande de vingt chiffres parlants défile lentement, s'arrête sous le pointeur et se tire à la main. Les marges suivent une seule échelle d'espacement. Chaque graphique tient en un titre et son dessin ; un bouton « Aide » dit comment le lire, sans consigne affichée en permanence ; la domination se lit en une colonne par saison, la part prise par le premier de la saison, et les carrières en lignes séparées, une barre par saison. Vue d'ensemble : la page se lit en sections titrées, une idée par section (« Les carrières », « Le départ », « Comparer »), avec des raccourcis dans la barre du haut ; sous le premier écran, six graphiques simples sont posés d'office, sans sous-onglet ; le choix pilotes, écuries ou nations se fait par onglets, jamais par menu déroulant (38 formes existent en tout, recalculées dans le navigateur à partir des 26 000 résultats et toutes liées entre elles). À la première visite, l'histoire se rejoue en six secondes : le chiffre monte, le classement se réordonne, les circuits s'allument, les saisons se remplissent ; un geste suffit à passer. Le premier écran est un poste de pilotage : un titre (« Lewis Hamilton en tête avec 106 victoires ») et trois chiffres clés à côté, puis le classement (pilotes, écuries, nations) et la carte du monde à la même hauteur, la carte filant jusqu'au bord de l'écran, puis la bande de chiffres parlants et, sur toute la largeur, le temps (saisons, domination, records, champions) : dans la frise des saisons, la part du meilleur pilote est à la couleur de son écurie et le reste du plateau en gris clair. Survoler un nom du classement allume ses saisons dans la frise. Sur chaque graphique en colonnes, la moyenne est tracée d'un trait de la couleur d'accent, avec sa valeur ; dans la frise des saisons, elle porte sur le meilleur pilote de chaque saison (le nombre de Grands Prix change d'une saison à l'autre, la moyenne des totaux ne dirait rien). Les filtres actifs ont leur propre ligne sous les chiffres (« Filtré sur », une pastille par filtre, « Tout effacer »). Quand la mesure ou la sélection change, une notification brève, en haut à droite, dit ce que donne le nouveau calcul (« Poles : 1 172 poles, Lewis Hamilton en tête »). La page « Records » ouvre sur quatre records en grand (106 victoires, 7 titres, 19 victoires en une saison, 18 ans pour le plus jeune vainqueur), puis range les 83 records par famille, chaque ligne disant aussi qui suit (« devant Michael Schumacher, 91 victoires ») et dépliant ses dix premiers avec une barre d'écart. L'onglet « Une course » est en attente. Les sections apparaissent en fondu au défilement, séparées par de grands espaces, à la façon des pages produit d'Apple. Plus bas : la course au total et les plus longues séries, le classement décennie par décennie (six premiers de chaque décennie, une barre pour leur score, une courbe pour qui reste classé), la part des victoires selon la place de départ en simples colonnes, puis un tableau qui met sept mesures côte à côte (un clic sur une colonne trie, deux noms choisis se retrouvent face à face). Les animations sont volontairement lentes. Le menu du haut tient en quatre entrées : vue d'ensemble, fiches (pilotes, écuries, circuits, saisons, duel), records, une course. Un clic sur un pilote, une écurie, une nation, un circuit, une saison, une place sur la grille, une issue de course ou une case filtre tout le reste ; deux à quatre éléments choisis sur le même axe se comparent partout en couleurs ; on brosse une plage de saisons ou d'âges ; chaque élément peut être « éclaté » dans un nouveau graphique épinglé ; on change la forme de chaque emplacement par ses onglets et on l'élargit (choix mémorisés ; un graphique ne peut plus être retiré par erreur). Tout est cliquable : chaque clic ouvre un panneau de détail (les 27 mesures de l'élément, sa répartition par saison, écurie, circuit, grille, les courses derrière le chiffre), et chaque ligne de ce panneau ouvre le niveau suivant, jusqu'au classement complet d'un Grand Prix ou au rang d'un pilote sur une statistique. Formes disponibles : classements, colonnes, grille de départ dessinée, anneau, grille vers arrivée, nuage de points, podium, code-barres des 1 172 Grands Prix, fil du record, montée cumulée, tableau croisé, classement décennie par décennie, grande carte du monde manipulable (on la glisse, on zoome à la molette, au pincement ou au double-clic, on l'agrandit ; quatre couches : circuits, pays hôtes, nations des pilotes, nations des écuries ; la trame de points laisse place aux contours quand on approche ; un cadre résume ce qui est à l'écran ; calendrier d'une saison tracé de manche en manche, fiche de chaque circuit au survol), tracés des circuits qui se dessinent, entonnoir de l'engagement à la victoire, plus longues séries, pyramide, compte-tours, frise des règnes, horloge des mois, partage de chaque saison entre écuries ou pilotes (colonnes de 0 à 100 %), carrières en lignes (une barre par saison), rubans de la grille à l'arrivée ; chaque ligne de classement porte la mini-courbe de sa carrière. 27 mesures (victoires, poles, podiums, points, hat-tricks, victoires depuis la pole ou à domicile, remontées, abandons, casses, moyennes, vainqueurs différents) sur 17 axes, en total ou par départ, et une rangée de « chiffres parlants » recalculés à chaque filtre. Les agrégats de la vue d'ensemble sont identiques aux tables vérifiées pour les 793 pilotes et les 166 écuries. Bouton « Le copilote » (un petit casque de robot) : on interroge les données en français (« Qui a le plus gagné à Monaco ? », « Senna ou Prost ? », « poles de Ferrari depuis 2000 »), la réponse est calculée par le même moteur que la page et un lien l'affiche à l'écran. Recherche (Ctrl K), liens directs (`#pilote-senna`, `#saison-1988`, `#duel-senna-vs-prost`). Autres vues, elles aussi entièrement cliquables : fiche pilote (une barre par saison qui range ses Grands Prix en victoires, 2e ou 3e, dans les points, sans point et abandons, avec son rang au championnat, ses écuries et ses circuits), duel, saisons (bataille pour le titre, classements pilotes et constructeurs, chiffres de la saison), écuries (mesure la plus parlante saison par saison, circuits, pilotes), circuits (tracé, rois et écuries du circuit, chaque édition) et livre des records. La fiche d'un pilote affiche sa photo quand sa page Wikipédia en propose une sous licence libre (Wikimedia Commons) : elle est chargée par le navigateur du visiteur, jamais stockée dans le dépôt, et créditée par un lien vers sa page d'origine ; sans photo libre, la fiche reste telle quelle. Un drapeau accompagne chaque nationalité et chaque pays (dessins de country-flag-icons, licence MIT ; pas de drapeau pour les États disparus, Allemagne de l'Est et Rhodésie, plutôt qu'un drapeau faux). Les années se lisent de la plus récente à la plus ancienne, l'en-tête d'un pilote donne son écurie actuelle (« aujourd'hui chez Ferrari ») et un champ de recherche bien visible permet d'en changer. Mouvement discret partout : changement de page en fondu, repère d'onglet qui glisse, titre et chiffres qui se posent, ligne survolée mise en avant, records qui se déplient en douceur, fil de lecture en haut de page ; tout se coupe avec le réglage « Animations » ou la préférence du système. Les fiches s'adaptent aux carrières courtes : les chiffres nuls disparaissent et laissent place à la meilleure arrivée et aux meilleures courses. La page lit `web/data/stats.js` (tables calculées), `web/data/f1db.js` (chaque résultat course par course, pour les recalculs dans le navigateur) et `web/data/geo.js` (terres du globe de Natural Earth, domaine public, et tracés de 40 circuits de [bacinger/f1-circuits](https://github.com/bacinger/f1-circuits), licence MIT), produits par la pipeline :

```bash
python -m src.stats.export_stats   # ou make stats ; aussi l'étape stats de python -m src.pipeline
python -m src.stats.verify         # ou make verify : recoupe les chiffres avec les références officielles
python -m src.stats.export_geo     # ou make geo : fonds de carte (demande le réseau ; web/data/geo.js est versionné)
python -m src.stats.export_flags   # ou make flags : drapeaux (demande le réseau ; web/data/flags.js est versionné)
```

Les tables sont aussi écrites dans `exports/stats/` (un Parquet par catégorie et `stats.json`). Les calculs sont dans `src/stats/catalog.py`.

Les chiffres sont recoupés avec les références officielles : les 77 champions pilotes, les 69 champions constructeurs, la manche du titre de 2019 à 2026, les bilans de 18 grands pilotes et de 13 constructeurs, plus deux contrôles internes (victoires et points recomptés contre les classements officiels de chaque saison). Résultat du 10/12/2026 sur 1950-2026 : [docs/stats_verification.md](docs/stats_verification.md).

| Catégorie | Statistiques |
|---|---|
| Pilotes | départs, victoires, poles, podiums, points (sprints inclus), points recalculés au barème actuel, meilleurs tours, hat-tricks, premières lignes, titres et vice-titres, taux de victoire, de pole, de podium, conversion pole en victoire, grille et arrivée moyennes, places gagnées, victoire partie de plus loin, victoires à domicile, abandons (casse, accident), disqualifications, tours parcourus, séries (victoires, podiums, points, arrivées), âges (débuts, 1er podium, 1re pole, 1re victoire, 1er titre, dernière course), longévité, équipes, circuits gagnés, Elo final et record |
| Coéquipiers | par saison et sur la carrière : devant en course, devant sur la grille, points, devant en qualifications (2003+) |
| Équipes | Grands Prix, victoires, doublés, podiums, poles, premières lignes monopolisées, meilleurs tours, points, titres constructeurs, pilotes employés et vainqueurs, séries de victoires, plus longue disette, meilleure saison, taux d'abandon et de casse |
| Saisons | champion, marge, manche où le titre est joué (1991+), part des victoires du champion, vainqueurs et poleman différents, débutants, plus jeune et plus vieux vainqueur, efficacité de la pole, abandons |
| Circuits | éditions, roi du circuit (pilote et équipe), victoires depuis la pole, victoire partie de plus loin, abandons |
| Nationalités, décennies | pilotes, vainqueurs, victoires, titres par nationalité ; pilote et équipe dominants par décennie |
| Qualifications (2003+, l'API a des trous avant) | poles en qualifications, Q3 atteintes, écart médian à la pole, duel de qualifs avec le coéquipier |
| Arrêts au stand (2012+) | arrêt le plus rapide et médian par équipe et par saison, arrêts par course |

Définitions : un départ exclut les forfaits et les non-qualifiés ; la pole est la 1re place sur la grille, comme dans les statistiques officielles (un pilote pénalisé après les qualifications perd la pole), sauf aux week-ends sprint de 2022 où elle revenait au plus rapide des qualifications ; l'API ne donne le meilleur tour qu'à partir de 2004, donc meilleurs tours et hat-tricks ne comptent que depuis 2004 ; la cause d'un abandon est déduite du statut de l'API ; une voiture partagée (années 1950) compte une victoire pour chacun des deux pilotes, comme dans les statistiques officielles, mais une seule pour l'équipe. Les équipes sont regroupées par châssis : l'API sépare Lotus-Climax et Lotus-Ford, la page compte Team Lotus.

## Structure

```
src/
├── config.py                   # chemins et URL de l'API (aucun effet de bord à l'import)
├── pipeline.py                 # point d'entrée unique : ingest, process, export, report
├── data/
│   ├── get_historical_data.py  # historique via Jolpica
│   ├── get_modern_data.py      # données récentes via FastF1
│   ├── ingest_pitstops.py      # arrêts au stand (2012 à aujourd'hui)
│   ├── process_f1_data.py      # nettoyage et format Parquet (résultats, sprints, qualifs, classements)
│   ├── schemas.py              # schémas pandera des tables traitées
│   └── export_for_powerbi.py   # export tabulaire et Elo
├── features/
│   └── telemetry.py            # comparaison de tours pilote contre pilote (FastF1)
├── dashboard/
│   ├── data.py                 # écarts, relais, arrêts, course de démonstration
│   └── export.py               # écrit web/data/race.js pour le tableau de bord
└── stats/
    ├── catalog.py                      # catalogue de statistiques (pilotes, équipes, saisons, records...)
    ├── export_stats.py                 # écrit exports/stats/ et web/data/stats.js
    ├── export_geo.py                   # écrit web/data/geo.js (terres du globe, tracés des circuits)
    ├── export_flags.py                 # écrit web/data/flags.js (drapeaux des nationalités et des pays)
    ├── verify.py                       # recoupe les statistiques avec les références officielles
    ├── generate_statistical_report.py  # génère le notebook d'analyse
    └── run_report.py                   # exécute le notebook et enregistre ses sorties dans exports/
notebooks/
└── f1_statistical_analysis.ipynb  # notebook de référence, versionné sans sorties
web/
├── index.html                  # tableau de bord d'une course (page statique)
├── stats.html                  # JAMBAR F1, explorateur interactif des stats
└── data/
    ├── race.js                 # course affichée, générée par src.dashboard.export
    ├── stats.js                # statistiques affichées, générées par src.stats.export_stats
    ├── f1db.js                 # chaque résultat course par course, généré par src.stats.export_stats
    ├── flags.js                # drapeaux, générés par src.stats.export_flags
    └── geo.js                  # fonds de carte, générés par src.stats.export_geo
tests/                          # tests pytest et jeu de données réduit (tests/fixtures/raw)
Makefile                        # raccourcis vers src.pipeline
```

## Lancer la pipeline

Tout passe par un seul point d'entrée, à lancer depuis la racine du projet :

```bash
python -m src.pipeline                   # toutes les étapes, en réutilisant data/raw
python -m src.pipeline --from-scratch    # efface data/ (brut compris), cache/ et exports/, puis retélécharge tout
python -m src.pipeline --clean --steps process,export,stats,report   # sans réseau, à partir de data/raw
```

| Étape | Ce qu'elle fait | Sortie |
|---|---|---|
| `ingest` | historique Jolpica (référentiels, résultats, sprints, qualifications, classements pilotes et constructeurs) et arrêts au stand | `data/raw/` |
| `process` | nettoyage, validation pandera, Parquet | `data/processed/` |
| `export` | jeu consolidé pour Power BI, avec Elo et durée moyenne des arrêts | `exports/f1_master_dataset.csv` |
| `stats` | catalogue de statistiques | `exports/stats/`, `web/data/stats.js` |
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
- L'export d'une vraie course pour le tableau de bord (`--year`) n'a été vérifié que sur des données de test au format FastF1 : à confirmer sur une première session réelle.

## Licence

MIT. Voir [LICENSE](LICENSE).
