<div align="center">

# JAMBAR F1

**Toute l'histoire de la Formule 1, de 1950 à 2026, collectée, vérifiée et rendue explorable.**

[![CI](https://github.com/MamadouLamineDiamban/f1_data_engine/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/MamadouLamineDiamban/f1_data_engine/actions/workflows/ci.yml)
![Python 3.12+](https://img.shields.io/badge/python-3.12%2B-3776AB)
![pandas](https://img.shields.io/badge/pandas-Parquet-150458)
![pandera](https://img.shields.io/badge/pandera-schémas-4C8BF5)
![FastF1](https://img.shields.io/badge/FastF1-télémétrie-E10600)
[![Licence MIT](https://img.shields.io/badge/licence-MIT-2EA44F)](LICENSE)

### [Ouvrir le site](https://rawcdn.githack.com/MamadouLamineDiamban/f1_data_engine/da4bcf77b2d21b51d21c4e0a421680921f43b664/web/stats.html)

[English](https://rawcdn.githack.com/MamadouLamineDiamban/f1_data_engine/da4bcf77b2d21b51d21c4e0a421680921f43b664/web/stats.html?lang=en), [العربية](https://rawcdn.githack.com/MamadouLamineDiamban/f1_data_engine/da4bcf77b2d21b51d21c4e0a421680921f43b664/web/stats.html?lang=ar), [Español](https://rawcdn.githack.com/MamadouLamineDiamban/f1_data_engine/da4bcf77b2d21b51d21c4e0a421680921f43b664/web/stats.html?lang=es), [Français](https://rawcdn.githack.com/MamadouLamineDiamban/f1_data_engine/da4bcf77b2d21b51d21c4e0a421680921f43b664/web/stats.html?lang=fr), [Português](https://rawcdn.githack.com/MamadouLamineDiamban/f1_data_engine/da4bcf77b2d21b51d21c4e0a421680921f43b664/web/stats.html?lang=pt)

![JAMBAR F1 : barre des mesures en diodes, globe des circuits, fiches, circuit en 3D, records, duel](docs/jambar_f1_2026-12-13j.gif)

| 1 172 | 26 037 | 793 | 268 | 26 | 74 |
|:-:|:-:|:-:|:-:|:-:|:-:|
| Grands Prix | résultats | pilotes | contrôles officiels | circuits en 3D | tests |

</div>

## La démarche

| Étape | Ce qui a été fait |
|---|---|
| **Collecte** | Historique 1950-2026 depuis une API plafonnée à ~500 requêtes/h : pagination, reprises sur erreur, écriture tout ou rien. Télémétrie FastF1 pour 26 circuits. |
| **Qualité** | 7 schémas pandera (types, plages, unicité des clés) avant l'écriture en Parquet. 74 tests unitaires, intégration continue sur Python 3.12 et 3.13. |
| **Validation** | 268 contrôles contre les références officielles : [264 exacts](docs/stats_verification.md), 4 écarts d'un ou deux départs, dus à une ambiguïté de la source et documentés. |
| **Biais traités** | Barème de points unique pour comparer les époques. Casses mécaniques retirées des duels entre coéquipiers (aléa non imputable au pilote). Indianapolis 500 exclue des duels (engagés indépendants regroupés par châssis). Séries incomplètes signalées : meilleurs tours depuis 2004, qualifications depuis 2003. |
| **Modèles** | Elo par confrontations deux à deux à chaque course (K = 6) : il note le couple pilote et voiture, et il est présenté comme tel. Pic de carrière en fenêtre glissante de 3 saisons, 15 départs minimum. |
| **Restitution** | Agrégations croisées dans le navigateur sur 26 037 résultats stockés en colonnes typées, moins de 2 ms par filtre. Télémétrie rééchantillonnée tous les 10 m et rendue en 3D. Chiffre clé affiché en diodes, échantillonnées sur la police par rastérisation. Assistant qui interroge les fonctions de calcul : aucun chiffre n'est généré par le modèle de langage. Sans modèle, un analyseur maison comprend le jargon et les surnoms, et répond aussi sur le règlement année par année depuis 1950, l'histoire des écuries et les grandes affaires ; une ville sans circuit est ramenée au circuit le plus proche par distance géodésique, et les fautes de frappe sont corrigées par distance d'édition. |
| **Langues** | Site en 5 langues, dont l'arabe de droite à gauche. Les 1 212 textes affichés sont repérés dans le code par analyse syntaxique (AST) puis traduits ; accords par règles de pluriel `Intl`, ordinaux, nombres et dates au format de chaque langue. Chaque paquet est contrôlé à la construction : mêmes balises, mêmes variables. |

## Ce que disent les données

- **La fiabilité a changé le sport.** Près d'un engagé sur deux abandonnait dans les années 1950 (48 % en moyenne par saison), contre 12,5 % dans les années 2020.
- **La pole compte de plus en plus.** 38 % des victoires partaient de la pole entre 1950 et 1979, 53 % depuis 2010.
- **À barème égal, Fangio reste au sommet.** Meilleur pic sur trois saisons : Fangio 1954-1956 (20,7 points par course), devant Verstappen 2021-2023 (20,4) et Hamilton 2018-2020 (19,9).

**Outils** : Python, pandas, pandera, Parquet, FastF1, pytest, GitHub Actions, JavaScript, Canvas.

## La pipeline

```mermaid
flowchart LR
  A[API Jolpica<br/>1950 à 2026] --> B[ingest]
  F[FastF1<br/>télémétrie] --> T[tracks3d]
  B --> C[process<br/>pandera, Parquet]
  C --> D[stats<br/>catalogue]
  C --> E[export<br/>Power BI, Elo]
  D --> V[verify<br/>268 contrôles]
  D --> W((JAMBAR F1))
  T --> W
```

```bash
pip install -r requirements.txt
python -m src.pipeline                                               # tout reconstruire
python -m src.pipeline --clean --steps process,export,stats,report   # sans réseau
make test lint verify
```

Le dépôt contient déjà les données du site : il suffit d'ouvrir `web/stats.html`. Le détail des statistiques est dans [docs/statistiques.md](docs/statistiques.md).

## Sources

Résultats : [Jolpica](https://github.com/jolpica/jolpica-f1). Télémétrie : [FastF1](https://github.com/theOehrly/Fast-F1). Tracés : [bacinger/f1-circuits](https://github.com/bacinger/f1-circuits). Fond de carte : Natural Earth. Drapeaux : [country-flag-icons](https://github.com/catamphetamine/country-flag-icons). Photos : Wikimedia Commons, créditées sur chaque fiche.

Limites : la 3D couvre les circuits courus en 2021 et 2022 (seules mesures en accès libre) ; tracés 2D pour 40 circuits sur 78, les anciens étant placés sur une carte locale ; meilleurs tours comptés depuis 2004, qualifications depuis 2003, arrêts au stand depuis 2012.

---

Conçu et réalisé de bout en bout par [Mamadou Lamine Diamban](https://github.com/MamadouLamineDiamban), de la collecte des données jusqu'au site. Pipeline sous licence MIT ; site JAMBAR F1 © 2026 Mamadou Lamine Diamban, tous droits réservés ; données Jolpica F1 (CC BY-NC-SA 4.0). Détail dans [LICENSE](LICENSE).
