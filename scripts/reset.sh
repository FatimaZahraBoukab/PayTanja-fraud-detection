#!/usr/bin/env bash
# Remet le projet à zéro : topics Kafka, tables Iceberg, checkpoints, Cassandra. DESTRUCTIF.
cd "$(dirname "$0")/.." || exit 1
read -r -p "Tout effacer (topics, Iceberg, checkpoints, Cassandra) ? Tape OUI : " rep
[ "$rep" = "OUI" ] || { echo "annulé"; exit 1; }

KT="docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092"
docker compose --profile spark restart spark          # arrête le pipeline
for t in transactions alertes; do $KT --delete --topic $t 2>/dev/null; done
for i in $(seq 1 30); do
  n=$($KT --list | grep -c -E '^(transactions|alertes)$')
  [ "$n" = "0" ] && break
  sleep 2
done
$KT --create --topic transactions --partitions 6 --replication-factor 3 --config min.insync.replicas=2
$KT --create --topic alertes --partitions 3 --replication-factor 3 --config min.insync.replicas=2
docker exec spark rm -rf /data/warehouse /data/checkpoints /data/gold /data/pipeline.log
docker exec cassandra-1 cqlsh -e "TRUNCATE paytanja.transactions_par_carte;"
./scripts/init_ref.sh
echo "Reset terminé."
