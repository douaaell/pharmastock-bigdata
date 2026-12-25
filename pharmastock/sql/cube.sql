-- Cube analytique (Spark SQL) : ventes par pharmacie x catégorie x semaine, avec totaux.
-- La table gold.cube_ventes est produite par jobs/05_silver_to_gold.py (cube()). Ici, les requêtes de lecture.
-- niveau : p/T = pharmacie, c/T = catégorie, s/T = semaine ; T = total (colonne agrégée)

-- 1. Total par pharmacie (roll-up)
SELECT pharmacie_id, quantite FROM cube_ventes WHERE niveau = 'pTT' ORDER BY quantite DESC;

-- 2. Catégories : poids de chaque catégorie dans le réseau
SELECT categorie, quantite FROM cube_ventes WHERE niveau = 'TcT' ORDER BY quantite DESC;

-- 3. Évolution hebdomadaire du réseau
SELECT semaine, quantite FROM cube_ventes WHERE niveau = 'TTs' ORDER BY semaine;

-- 4. Pharmacie x catégorie (drill-down)
SELECT pharmacie_id, categorie, quantite FROM cube_ventes WHERE niveau = 'pcT';

-- 5. Produits à risque aujourd'hui (table predictions_rupture)
SELECT pharmacie, produit, categorie, stock_fin, round(couverture::numeric, 1) AS couverture_j, probabilite
FROM predictions_rupture WHERE rupture_7j_predite = 1 AND critique = 1 ORDER BY probabilite DESC LIMIT 20;
