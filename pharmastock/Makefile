# Raccourcis. Prérequis : Docker Desktop, Python 3.10+ (pandas, numpy) pour générer les données.
.PHONY: data up init simulation batch test stop clean
data:            ## génère 2 ans de données dans data/out (graine fixe) + dépôt fournisseurs du jour
	python data/generate_data.py --out data/out --depot lake/depot
up:              ## services de base + jobs streaming + restitution
	docker compose up -d --build zookeeper kafka mysql connect postgres mlflow kafka-ui
	docker compose up -d --build stream-cdc stream-temp airflow superset grafana
init:            ## charge MySQL puis enregistre le connecteur Debezium
	docker compose --profile init run --rm init-mysql
	docker compose --profile init run --rm register-connector
simulation:            ## simulateurs : caisses (MySQL) et capteurs (Kafka, avec une panne sur le frigo 3)
	docker compose --profile simulation up -d caisse capteurs
batch:           ## lance le DAG nocturne à la main
	docker compose exec airflow airflow dags unpause pharmastock_nightly
	docker compose exec airflow airflow dags trigger pharmastock_nightly
catalogue:       ## charge le catalogue dans Postgres
	docker compose exec airflow python /opt/pharmastock/governance/load_catalogue.py
test:            ## tests unitaires (Spark local, sans Docker)
	python -m pytest -q tests
stop:
	docker compose --profile simulation --profile init down
clean:
	docker compose --profile simulation --profile init down -v && rm -rf lake/* data/out
