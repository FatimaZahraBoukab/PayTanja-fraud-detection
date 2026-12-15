#!/usr/bin/env bash
# Installation et démarrage complets de PayTanja. Option : --avec-airflow
set -euo pipefail
cd "$(dirname "$0")/.."

echo "[1/7] Clé de pseudonymisation"
if [ ! -f .env ]; then
  python3 -c "import secrets; print('PSEUDO_KEY=' + secrets.token_hex(32))" > .env
  echo "  .env créé (clé aléatoire : à sauvegarder hors du dépôt)"
fi
mkdir -p data docs

echo "[2/7] Construction des images (la première fois : plusieurs minutes)"
docker compose --profile producteur --profile dashboard --profile airflow build

echo "[3/7] Kafka (3 brokers) et Cassandra"
docker compose --profile kafka up -d
docker compose up -d cassandra-1
KT="docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092"
for i in $(seq 1 40); do $KT --list > /dev/null 2>&1 && break; sleep 3; done
$KT --create --if-not-exists --topic transactions --partitions 6 --replication-factor 3 --config min.insync.replicas=2
$KT --create --if-not-exists --topic alertes --partitions 3 --replication-factor 3 --config min.insync.replicas=2

echo "[4/7] Schéma Cassandra (attente de l'état healthy, jusqu'à 4 minutes)"
for i in $(seq 1 48); do
  [ "$(docker inspect -f '{{.State.Health.Status}}' cassandra-1 2>/dev/null)" = "healthy" ] && break
  sleep 5
done
docker exec -i cassandra-1 cqlsh < sql/cassandra_schema.cql

echo "[5/7] Spark et dépendances Python"
docker compose --profile spark up -d spark
docker exec -u 0 spark python3 -m pip install --target /ivy/pylibs cassandra-driver numpy \
  || { docker exec -u 0 spark bash -c "apt-get update && apt-get install -y python3-pip" \
       && docker exec -u 0 spark python3 -m pip install --target /ivy/pylibs cassandra-driver numpy; }
./scripts/init_ref.sh

echo "[6/7] Pipeline streaming (avec relance automatique)"
docker exec -d spark bash /app/run_pipeline.sh

echo "[7/7] Tableau de bord"
docker compose --profile dashboard up -d dashboard
if [ "${1:-}" = "--avec-airflow" ]; then docker compose --profile airflow up -d airflow; fi

echo
echo "PayTanja est démarré."
echo "  Tableau de bord : http://localhost:8501"
echo "  Spark UI        : http://localhost:4040"
echo "  Airflow         : http://localhost:8080 (si --avec-airflow)"
echo "  Générer du trafic : ./scripts/prod.sh producteur.py --duree 60"
