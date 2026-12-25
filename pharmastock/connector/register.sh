#!/bin/sh
# Enregistre le connecteur Debezium (le sel de hachage vient de .env, jamais écrit dans le dépôt).
set -e
until curl -sf http://connect:8083/connectors >/dev/null; do echo "attente de Kafka Connect..."; sleep 3; done
envsubst < /connector/connecteur.json.template > /tmp/connecteur.json
curl -s -X POST -H "Content-Type: application/json" -d @/tmp/connecteur.json http://connect:8083/connectors || true
echo; curl -s http://connect:8083/connectors/pharma-connector/status
