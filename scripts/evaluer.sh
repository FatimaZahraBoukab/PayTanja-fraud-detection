#!/usr/bin/env bash
# Usage : ./scripts/evaluer.sh "AAAA-MM-JJ HH:MM:SS"   (début UTC de la période de test)
set -euo pipefail
cd "$(dirname "$0")/.."
[ $# -eq 1 ] || { echo "Usage : $0 \"AAAA-MM-JJ HH:MM:SS\""; exit 1; }
SUBMIT="docker exec -e PYTHONPATH=/ivy/pylibs spark /opt/spark/bin/spark-submit --master local[2] --driver-memory 1g \
  --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 --conf spark.jars.ivy=/ivy"
$SUBMIT /app/batch/bronze_to_silver.py --jour "" 2>&1 | grep -E "^>>|Error|Exception"
$SUBMIT /app/batch/evaluation.py --depuis "$1" 2>&1 | grep -E "^>>|Error|Exception" | tee docs/evaluation.txt
$SUBMIT /app/batch/ml_score.py --depuis "$1" 2>&1 | grep -E "^>>|Error|Exception" | tee docs/ml_score.txt
