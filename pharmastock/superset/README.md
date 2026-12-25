# Dashboard métier (Superset)

1. http://localhost:8088, compte admin / admin (à changer).
2. Settings > Database Connections > + Database > PostgreSQL :
   `postgresql://pharma:pharma@postgres:5432/serving`
3. Datasets : `predictions_rupture`, `cube_ventes`, `alertes_froid_v`.
4. Graphiques (les requêtes sont dans `sql/cube.sql`) :
   - Big Number : nombre de produits critiques à risque (`rupture_7j_predite = 1 AND critique = 1`)
   - Table : top 20 produits à risque (pharmacie, produit, stock, couverture en jours, probabilité)
   - Bar chart : quantité vendue par catégorie (`niveau = 'TcT'`)
   - Line chart : ventes hebdomadaires du réseau (`niveau = 'TTs'`)
   - Heatmap : pharmacie x catégorie (`niveau = 'pcT'`)
   - Table : incidents froid (`alertes_froid_v`)
5. Assembler les graphiques dans un dashboard "PharmaStock - pilotage" avec un filtre natif sur `ville`.
6. Rôles : voir `governance/roles.sql` (un rôle Superset par profil, filtre de ligne sur la pharmacie pour le pharmacien).
