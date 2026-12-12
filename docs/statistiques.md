# Les statistiques en détail

Les calculs sont dans `src/stats/catalog.py`. Ils sont écrits dans `exports/stats/` (un Parquet par catégorie et `stats.json`) et dans `web/data/stats.js`, que lit le site.

## Ce qui est calculé

| Catégorie | Statistiques |
|---|---|
| Pilotes | départs, victoires, poles, podiums, points (sprints inclus), points recalculés au barème actuel, meilleurs tours, hat-tricks, premières lignes, titres et vice-titres, taux de victoire, de pole, de podium, conversion pole en victoire, grille et arrivée moyennes, places gagnées, victoire partie de plus loin, victoires à domicile, abandons (casse, accident), disqualifications, tours parcourus, séries (victoires, podiums, points, arrivées), âges (débuts, 1er podium, 1re pole, 1re victoire, 1er titre, dernière course), longévité, équipes, circuits gagnés, Elo final et record |
| Coéquipiers | par saison et sur la carrière : devant en course, devant en course casses exclues (une course où l'un des deux casse ne compte pas), devant sur la grille, points, devant en qualifications (2003+). L'Indianapolis 500 (1950-1960) est écartée : ses engagés indépendants y sont rangés par châssis. |
| Pic de carrière | meilleures trois saisons d'affilée de chaque pilote, en points par départ au barème actuel (15 départs minimum sur la période) |
| Équipes | Grands Prix, victoires, doublés, podiums, poles, premières lignes monopolisées, meilleurs tours, points, titres constructeurs, pilotes employés et vainqueurs, séries de victoires, plus longue disette, meilleure saison, taux d'abandon et de casse |
| Saisons | champion, marge, manche où le titre est joué (1991+), part des victoires du champion, vainqueurs et poleman différents, débutants, plus jeune et plus vieux vainqueur, efficacité de la pole, abandons |
| Circuits | éditions, roi du circuit (pilote et équipe), victoires depuis la pole, victoire partie de plus loin, abandons |
| Nationalités, décennies | pilotes, vainqueurs, victoires, titres par nationalité ; pilote et équipe dominants par décennie |
| Qualifications (2003+, l'API a des trous avant) | poles en qualifications, Q3 atteintes, écart médian à la pole, duel de qualifs avec le coéquipier |
| Arrêts au stand (2012+) | arrêt le plus rapide et médian par équipe et par saison, arrêts par course |

## Définitions

Un départ exclut les forfaits et les non-qualifiés ; la pole est la 1re place sur la grille, comme dans les statistiques officielles (un pilote pénalisé après les qualifications perd la pole), sauf aux week-ends sprint de 2022 où elle revenait au plus rapide des qualifications ; l'API ne donne le meilleur tour qu'à partir de 2004, donc meilleurs tours et hat-tricks ne comptent que depuis 2004 ; la cause d'un abandon est déduite du statut de l'API ; une voiture partagée (années 1950) compte une victoire pour chacun des deux pilotes, comme dans les statistiques officielles, mais une seule pour l'équipe. Les équipes sont regroupées par châssis : l'API sépare Lotus-Climax et Lotus-Ford, la page compte Team Lotus.

## Vérification

Les chiffres sont recoupés avec les références officielles : les 77 champions pilotes, les 69 champions constructeurs, la manche du titre de 2019 à 2026, les bilans de 18 grands pilotes et de 13 constructeurs, plus deux contrôles internes (victoires et points recomptés contre les classements officiels de chaque saison). Résultat du 10/12/2026 sur 1950-2026 : [stats_verification.md](stats_verification.md).
