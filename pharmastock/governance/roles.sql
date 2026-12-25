-- Rôles de la couche de service (Postgres). À exécuter APRÈS le premier passage du DAG
-- (les tables cube_ventes et predictions_rupture doivent exister).
CREATE ROLE pharmacien NOLOGIN;
CREATE ROLE logistique NOLOGIN;
CREATE ROLE data_team NOLOGIN;
CREATE ROLE dpo NOLOGIN;

GRANT SELECT ON predictions_rupture, alertes_froid_v, mesures_recentes TO pharmacien;
GRANT SELECT ON predictions_rupture, cube_ventes, alertes_froid_v TO logistique;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO data_team;
GRANT SELECT ON audit_rgpd TO dpo;

-- Un pharmacien ne voit que sa pharmacie (le numéro est posé par la session : SET app.pharmacie_id = '3')
ALTER TABLE predictions_rupture ENABLE ROW LEVEL SECURITY;
CREATE POLICY pharmacie_seulement ON predictions_rupture FOR SELECT TO pharmacien
  USING (pharmacie_id = current_setting('app.pharmacie_id', true)::int);
CREATE POLICY tout_voir ON predictions_rupture FOR SELECT TO logistique, data_team USING (true);
