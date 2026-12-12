<div align="center">

# JAMBAR F1

**Toute l'histoire de la Formule 1, de 1950 à 2026, collectée, vérifiée et rendue explorable.**

[![CI](https://github.com/MamadouLamineDiamban/f1_data_engine/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/MamadouLamineDiamban/f1_data_engine/actions/workflows/ci.yml)
![Python 3.12+](https://img.shields.io/badge/python-3.12%2B-3776AB)
![pandas](https://img.shields.io/badge/pandas-Parquet-150458)
![pandera](https://img.shields.io/badge/pandera-schémas-4C8BF5)
![FastF1](https://img.shields.io/badge/FastF1-télémétrie-E10600)
[![Licence MIT](https://img.shields.io/badge/licence-MIT-2EA44F)](LICENSE)

### [Ouvrir le site](https://raw.githack.com/MamadouLamineDiamban/f1_data_engine/master/web/stats.html)

![JAMBAR F1 : globe des circuits, fiches, circuit en 3D, records, duel](docs/jambar_f1.gif)

| 1 172 | 26 037 | 793 | 268 | 26 | 74 |
|:-:|:-:|:-:|:-:|:-:|:-:|
| Grands Prix | résultats | pilotes | contrôles officiels | circuits en 3D | tests |

</div>

## Sous le capot

**Une collecte qui ne ment pas.** L'historique complet vient d'une API limitée à environ 500 requêtes par heure : reprises automatiques, et une réponse incomplète n'est jamais écrite. Sept schémas pandera valident chaque table avant le passage en Parquet.

**Des chiffres audités.** 268 contrôles contre les sources officielles (champions, records, bilans de carrière) : 264 exacts, 4 à deux départs près, expliqués dans [le rapport](docs/stats_verification.md). Les règles métier sont écrites et testées : pole, voitures partagées des années 50, écuries regroupées par châssis.

**Un moteur d'analyse dans le navigateur.** Les 26 037 résultats tiennent en colonnes typées. Chaque clic croise pilote, écurie, circuit, nation et saison, puis recalcule tout en moins de 2 ms, sans serveur.

**De la télémétrie en 3D.** Pour 26 circuits, un vrai tour mesuré sur la voiture : vitesse, freinage, rapports et relief, rééchantillonnés tous les 10 m. Le tour est choisi automatiquement : le plus rapide du week-end, chrono validé, tracé qui se referme. Le rendu 3D est fait main, en Canvas 2D.

**Comparer les époques.** Classement Elo course par course, points ramenés au barème actuel, meilleur pic de chaque pilote sur trois saisons, duels entre coéquipiers sans les courses perdues sur casse mécanique.

**Un assistant.** On pose sa question en français, la réponse est calculée par les fonctions du site : aucun chiffre inventé.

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

Limites : la 3D couvre les circuits courus en 2021 et 2022 (seules mesures en accès libre) ; meilleurs tours comptés depuis 2004, qualifications depuis 2003, arrêts au stand depuis 2012.

MIT, voir [LICENSE](LICENSE).
