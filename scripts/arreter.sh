#!/usr/bin/env bash
# Arrête tous les services sans supprimer les données.
cd "$(dirname "$0")/.." || exit 1
docker compose --profile kafka --profile spark --profile producteur --profile dashboard --profile airflow stop
docker compose stop cassandra-1
