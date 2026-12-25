# Résultats sur l'échantillon de test local

Exécution locale sans Docker (Spark 3.5.1, Parquet), données générées avec
`python data/generate_data.py --produits 60 --jours 400` (graine 7) : 12 pharmacies, 60 produits,
288 000 lignes de stock journalier, 197 857 lignes de ventes. Ce n'est pas le jeu complet (300 produits, 730 jours).
Les chiffres du rapport final viendront de l'exécution complète.

Découpage par date : test à partir du 2026-09-09 (90 jours), validation sur les 60 jours précédents,
purge de 7 jours entre les blocs. Taux de ruptures positives dans le train : 17.8 %.

| Modèle | AUC validation | AUC-PR validation |
|---|---|---|
| RandomForest (60 arbres, profondeur 8) | 0.815 | 0.372 |
| GBT (40 itérations, profondeur 5) | 0.817 | 0.374 |

Modèle retenu : gbt. Seuil choisi sur la validation (rappel visé d'au moins 85 %) : 0.3.

| Test | Valeur |
|---|---|
| AUC | 0.840 |
| AUC-PR | 0.578 |
| Rappel (ruptures détectées) | 0.912 |
| Précision | 0.290 |
| F1 | 0.440 |

Matrice de confusion sur le test : vrais positifs 10568, faux positifs 25915, faux négatifs 1018, vrais négatifs 28019.

À commenter dans le rapport : la précision est faible (environ une alerte sur trois est une vraie rupture) parce
que le seuil favorise le rappel ; la période de test couvre l'épidémie de grippe de novembre et décembre, où les
ruptures sont plus fréquentes que dans le train, donc l'AUC-PR du test est plus élevée que celle de la validation.
Le jeu est simulé : ces scores ne disent rien sur de vraies pharmacies.

## Choix du seuil (validation)

Le seuil retenu (0.3) est le plus grand qui garde un rappel d'au moins 85 %. Balayage complet (la courbe est tracée dans `_status/courbe_pr.png`) :

| Seuil | Précision | Rappel | F1 |
|---|---|---|---|
| 0.05 | 0.123 | 0.998 | 0.218 |
| 0.10 | 0.142 | 0.990 | 0.248 |
| 0.15 | 0.158 | 0.972 | 0.272 |
| 0.20 | 0.169 | 0.951 | 0.286 |
| 0.25 | 0.178 | 0.922 | 0.298 |
| 0.30 | 0.191 | 0.887 | 0.314 |
| 0.35 | 0.208 | 0.828 | 0.332 |
| 0.40 | 0.235 | 0.737 | 0.357 |
| 0.45 | 0.269 | 0.634 | 0.378 |
| 0.50 | 0.309 | 0.539 | 0.393 |
| 0.55 | 0.343 | 0.456 | 0.391 |
| 0.60 | 0.372 | 0.408 | 0.390 |
| 0.65 | 0.410 | 0.379 | 0.394 |
| 0.70 | 0.466 | 0.311 | 0.373 |
| 0.75 | 0.505 | 0.263 | 0.346 |
| 0.80 | 0.560 | 0.210 | 0.306 |
| 0.85 | 0.592 | 0.140 | 0.227 |
| 0.90 | 0.788 | 0.010 | 0.020 |
| 0.95 | 0.000 | 0.000 | 0.000 |

## Segmentation KMeans (k = 3, silhouette 0,50)

| Segment | Produits | Rotation moyenne (unités/jour) | Taux de rupture |
|---|---|---|---|
| critique | 19 | 1,82 | 8,2 % |
| rotation rapide | 7 | 2,46 | 5,0 % |
| rotation lente | 34 | 1,66 | 2,9 % |
