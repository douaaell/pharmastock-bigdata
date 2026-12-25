-- Couche de service (Postgres) : lue par Superset et Grafana.
-- Les tables cube_ventes et predictions_rupture sont recréées par les jobs Spark (mode overwrite).
CREATE TABLE IF NOT EXISTS mesures_recentes (
  frigo_id INT, pharmacie_id INT, ts TIMESTAMP, temperature DOUBLE PRECISION);
CREATE INDEX IF NOT EXISTS idx_mesures_ts ON mesures_recentes(ts);

CREATE TABLE IF NOT EXISTS alertes_froid (
  frigo_id INT, fenetre_debut TIMESTAMP, fenetre_fin TIMESTAMP, tmin DOUBLE PRECISION,
  tmax DOUBLE PRECISION, tmoy DOUBLE PRECISION, nb BIGINT, gravite TEXT,
  recu_le TIMESTAMP DEFAULT now());
-- le mode update de Spark renvoie plusieurs fois la même fenêtre : on garde la dernière version
CREATE OR REPLACE VIEW alertes_froid_v AS
  SELECT DISTINCT ON (frigo_id, fenetre_debut) * FROM alertes_froid
  ORDER BY frigo_id, fenetre_debut, recu_le DESC;

CREATE TABLE IF NOT EXISTS stream_metrics (
  ts TIMESTAMP DEFAULT now(), requete TEXT, batch_id BIGINT,
  lignes_entree BIGINT, lignes_par_s DOUBLE PRECISION, lag BIGINT);

CREATE TABLE IF NOT EXISTS audit_rgpd (
  ts TIMESTAMP DEFAULT now(), action TEXT, cible TEXT, nb_lignes BIGINT, vacuum BOOLEAN);
