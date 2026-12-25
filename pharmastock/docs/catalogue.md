# Catalogue de données PharmaStock

| Table | Couche | Sensibilité | Rétention | Propriétaire | Description |
|---|---|---|---|---|---|
| bronze.ventes_cdc | bronze | donnee_sante_pseudonymisee | 24 mois | Membre 1 | événements Debezium bruts de la table ventes (JSON) |
| bronze.ventes_historique | bronze | donnee_sante_pseudonymisee | 24 mois | Membre 1 | historique des ventes chargé par fichier (batch) |
| bronze.temperatures | bronze | non_personnelle | 90 jours | Membre 1 | mesures brutes des capteurs des frigos |
| silver.ventes_hist | silver | donnee_sante_pseudonymisee | 24 mois | Membre 1 | ventes historiques typées et validées (Great Expectations) |
| silver.ventes_live | silver | donnee_sante_pseudonymisee | 24 mois | Membre 1 | état à jour des ventes issues du CDC |
| silver.stock_live | silver | non_personnelle | etat courant | Membre 1 | stock courant par pharmacie et produit (CDC) |
| silver.temperatures | silver | non_personnelle | 90 jours | Membre 1 | mesures de température valides |
| gold.stock_features | gold | non_personnelle | 24 mois | Membre 2 | features ML et étiquette rupture_7j par pharmacie, produit et jour |
| gold.cube_ventes | gold | non_personnelle | 24 mois | Membre 2 | cube pharmacie x catégorie x semaine |
| gold.predictions_rupture | gold | non_personnelle | 12 mois | Membre 2 | probabilité de rupture à 7 jours par produit et pharmacie |
| gold.incidents_froid | gold | non_personnelle | 24 mois | Membre 3 | fenêtres où un frigo est resté hors de 2 à 8 °C |
| gold.stock_features_courant | gold | non_personnelle | etat courant | Membre 2 | dernier jour de features, stock et commandes remplacés par ceux du chemin speed (réconciliation Lambda) |
| gold.segments_produits | gold | non_personnelle | 12 mois | Membre 2 | segmentation KMeans des produits (critique, rotation rapide, rotation lente) |

## Lignage (source vers table)

- mysql.pharma.ventes -> bronze.ventes_cdc
- data/out/ventes_historique.csv -> bronze.ventes_historique
- kafka.temperatures -> bronze.temperatures
- bronze.ventes_historique -> silver.ventes_hist
- bronze.ventes_cdc -> silver.ventes_live
- mysql.pharma.stock -> silver.stock_live
- bronze.temperatures -> silver.temperatures
- silver.ventes_hist -> gold.stock_features
- silver.ventes_live -> gold.stock_features
- silver.stock_hist -> gold.stock_features
- silver.calendrier -> gold.stock_features
- silver.fournisseurs -> gold.stock_features
- silver.ventes_hist -> gold.cube_ventes
- silver.ventes_live -> gold.cube_ventes
- silver.produits -> gold.cube_ventes
- gold.stock_features -> gold.predictions_rupture
- silver.stock_live -> gold.predictions_rupture
- silver.commandes_live -> gold.predictions_rupture
- silver.temperatures -> gold.incidents_froid
- gold.stock_features -> gold.stock_features_courant
- silver.stock_live -> gold.stock_features_courant
- silver.commandes_live -> gold.stock_features_courant
- gold.stock_features -> gold.segments_produits
- silver.produits -> gold.segments_produits
