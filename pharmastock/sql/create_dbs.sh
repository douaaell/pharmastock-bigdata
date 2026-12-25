#!/bin/bash
# La base "serving" est créée par POSTGRES_DB (puis serving_init.sql s'exécute dessus).
# On ajoute ici les bases de métadonnées d'Airflow et de Superset.
set -e
for db in airflow superset; do
  psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -c "CREATE DATABASE $db"
done
