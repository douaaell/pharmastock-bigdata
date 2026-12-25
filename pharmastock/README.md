# PharmaStock

Projet du module Processus Décisionnel en Big Data (2026/2027). Plateforme décisionnelle pour un réseau
de pharmacies : prédiction des ruptures de stock à 7 jours et surveillance de la chaîne du froid.

Équipe : [Membre 1] ingestion, lakehouse, qualité ; [Membre 2] analytics et ML ; [Membre 3] orchestration, restitution, gouvernance.

Le cahier des charges (avec les diagrammes UML) est le document PharmaStock - Cahier des charges, exportable en Word ou PDF.

## Architecture (Lambda + médaillon)

```
MySQL --binlog--> Debezium --> Kafka --+--> Spark Streaming (speed) --> Bronze --GX--> Silver(*_live) --+
Capteurs ---------------------> Kafka -+                                                               |
fichiers CSV (historique, dépôt nuit) --> Spark batch --> Bronze --GX--> Silver(*_hist) ----------------+--> Gold --> MLlib --> Postgres --> Superset
                                                                                                        |                    '--> Grafana (temps réel)
Airflow orchestre le batch, MLflow suit les modèles
```

Le code métier est commun aux deux chemins (`pharmastock/transform.py`) pour ne pas écrire deux fois la même
logique. Les deux chemins se rejoignent dans Gold : `jobs/05_silver_to_gold.py` écrit `gold.stock_features_courant`, le dernier
jour de l'historique batch dont le stock et les commandes en cours sont remplacés par ceux du chemin speed (CDC).
Le scoring (job 07) lit cette table.

## Lancement local (sans Docker)

Prérequis : Python 3.10 à 3.13 et Java 17 ou 21. Sous Windows, `winutils.exe` est téléchargé automatiquement dans `C:\hadoop\bin`.

```bash
pip install -r requirements.txt
python executer_local.py            # jeu réduit : 60 produits, 400 jours, environ 5 minutes
python executer_local.py --complet  # jeu complet : 300 produits, 730 jours
```

Le script génère les données, lance les tests puis les jobs 01, 04, 05, 06, 07 et 09. Les résultats sont dans
`lake/` : `lake/_status/metrics.json` (AUC, seuil, matrice de confusion), `lake/_status/courbe_pr.png`, tables Gold.
En local, Spark travaille en Parquet (pas de Delta) et sans Kafka, Postgres ni MLflow.

## Pile complète (Docker)

Elle ajoute le CDC, le streaming, Delta Lake, Airflow, MLflow et les dashboards. Prévoir 12 à 16 Go de RAM.

```bash
cp .env.example .env            # puis changer PSEUDO_SALT
python data/generate_data.py --out data/out --depot lake/depot
make up                         # 1er lancement : téléchargement des images, compter 10 à 15 min
make init                       # charge MySQL, enregistre Debezium
make simulation                 # caisses + capteurs (le frigo 3 tombe en panne après 3 min)
make batch                      # lance le DAG (ou attendre 02:00)
```

Sous Windows, remplacer `make ...` par les commandes `docker compose ...` du Makefile.

| Service  | URL                                                                                  |
| -------- | ------------------------------------------------------------------------------------ |
| Kafka UI | http://localhost:8090                                                                |
| Airflow  | http://localhost:8081 (admin / admin)                                                |
| MLflow   | http://localhost:5000                                                                |
| Superset | http://localhost:8088 (voir `superset/README.md`)                                    |
| Grafana  | http://localhost:3000 (admin / admin) : "monitoring temps réel" et "pilotage métier" |

## Organisation du dépôt

| Dossier                 | Contenu                                                                                                                                                                       |
| ----------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `data/generate_data.py` | générateur de données (graine 7, reproductible)                                                                                                                               |
| `simulator/`            | `caisse.py` (écritures MySQL), `capteurs.py` (Kafka), `load_mysql.py`                                                                                                         |
| `connector/`            | configuration Debezium et script d'enregistrement                                                                                                                             |
| `pharmastock/`          | module commun : config, transformations, qualité GX, MERGE CDC, métriques                                                                                                     |
| `jobs/`                 | 01 Bronze batch, 02 streaming CDC, 03 streaming températures, 04 Silver, 05 Gold (+ réconciliation), 06 entraînement, 07 scoring, 08 effacement RGPD, 09 KMeans, 10 rétention |
| `airflow/dags/`         | DAG `pharmastock_nightly`                                                                                                                                                     |
| `grafana/`, `superset/` | restitution : deux dashboards Grafana (monitoring temps réel, pilotage métier) et Superset en option                                                                          |
| `governance/`           | catalogue as code, rôles et filtre de ligne Postgres                                                                                                                          |
| `tests/`                | tests pytest (CDC, rejeu, dates Debezium, étiquette de rupture)                                                                                                               |

## Choix techniques à retenir

- Bronze en at-least-once, Silver idempotent : un lot rejoué après une panne ne crée pas de doublon (MERGE sur la clé).
- Suppressions : un événement `op = d` supprime la ligne de Silver, les tombstones sont ignorés. C'est ce qu'un
  incrémental par timestamp ne verrait pas.
- Great Expectations à l'entrée de Silver ; un lot non conforme va en `quarantaine/`, Silver n'est pas touché.
- Découpage du ML par date (train, validation, test sur les 90 derniers jours) avec 7 jours de purge, parce que l'étiquette regarde 7 jours dans le futur.
- Seuil de décision réglé sur la validation pour garder un rappel d'au moins 85 % : rater une rupture coûte plus cher qu'une fausse alerte. La courbe précision-rappel (`_status/courbe_pr.png`) justifie le choix.
- Segmentation KMeans des produits (critique, rotation rapide, rotation lente) dans `gold.segments_produits`.
- Durées de conservation appliquées par `jobs/10_retention.py` (ventes 24 mois, températures 90 jours), exécuté en fin de DAG.
- Catalogue : `governance/catalogue.yml` chargé dans Postgres (`catalogue_tables`, `catalogue_lignage`) à chaque passage du DAG, donc interrogeable depuis Grafana.
- Pseudonymisation du patient : hachage salé par Debezium (`column.mask.hash`) avant que la donnée n'arrive dans Kafka.

## RGPD

Voir `docs/rgpd.md`. Effacement d'un patient : `python jobs/08_rgpd_effacement.py --patient P00042 --vacuum`.

## État de validation

Exécuté et validé en local : `python executer_local.py` de bout en bout (génération, 6 tests, jobs 01, 04, 05, 06, 07, 09),
avec Python 3.13 + PySpark 4.0.1 + Java 21, et avec Python 3.12 + PySpark 3.5.1 (la version des images Docker).
Résultats dans `docs/resultats_echantillon.md`.

Pas encore exécuté de bout en bout : la pile Docker (docker-compose, Debezium et ses topics, jobs streaming 02 et 03,
MERGE, DELETE et VACUUM Delta dont le job de rétention 10, DAG Airflow, rendu des dashboards Grafana, Superset,
hash Debezium du patient). À valider à la première exécution de `make up`.
