#!/usr/bin/env bash
# Superviseur : relance le pipeline s'il s'arrête (contournement du bug SPARK-57438).
export PYTHONPATH=/ivy/pylibs
LOG=/data/pipeline.log
for tentative in $(seq 1 10); do
  echo "=== tentative $tentative : $(date -u +%FT%TZ) ===" >> $LOG
  /opt/spark/bin/spark-submit \
    --master 'local[4]' --driver-memory 2g \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.2,org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 \
    --conf spark.jars.ivy=/ivy \
    /app/10_pipeline.py >> $LOG 2>&1
  echo "=== pipeline arrêté (code $?) ; relance dans 5 s ===" >> $LOG
  sleep 5
done
echo "=== 10 tentatives épuisées, abandon ===" >> $LOG
