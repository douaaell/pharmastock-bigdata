-- Base source (OLTP) des pharmacies. Chargée au premier démarrage du conteneur MySQL.
CREATE DATABASE IF NOT EXISTS pharma;
USE pharma;

CREATE TABLE pharmacies (
  pharmacie_id INT PRIMARY KEY,
  nom VARCHAR(60), ville VARCHAR(40)
);
CREATE TABLE produits (
  produit_id INT PRIMARY KEY,
  nom VARCHAR(60), categorie VARCHAR(30),
  froid TINYINT, critique TINYINT, fournisseur_id INT
);
CREATE TABLE ventes (
  vente_id BIGINT AUTO_INCREMENT PRIMARY KEY,
  date_vente DATE NOT NULL,
  pharmacie_id INT NOT NULL, produit_id INT NOT NULL,
  quantite INT NOT NULL,
  patient_id VARCHAR(20) NULL,          -- identifiant brut : haché par Debezium avant Kafka
  INDEX idx_vente_date (date_vente)
);
CREATE TABLE stock (
  pharmacie_id INT NOT NULL, produit_id INT NOT NULL,
  quantite INT NOT NULL, seuil INT NOT NULL,
  maj_le DATETIME NOT NULL,             -- DATETIME(0) : Debezium l'envoie en millisecondes
  PRIMARY KEY (pharmacie_id, produit_id)
);
CREATE TABLE commandes_fournisseurs (
  commande_id BIGINT AUTO_INCREMENT PRIMARY KEY,
  pharmacie_id INT NOT NULL, produit_id INT NOT NULL,
  quantite INT NOT NULL,
  statut VARCHAR(20) NOT NULL,          -- CREEE, ENVOYEE, EN_TRANSIT, RECUE, ANNULEE
  date_prevue DATE NULL
);
GRANT ALL PRIVILEGES ON pharma.* TO 'mysqluser'@'%';
FLUSH PRIVILEGES;
