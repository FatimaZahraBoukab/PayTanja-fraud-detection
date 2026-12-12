#!/usr/bin/env bash
# Usage : ./scripts/sql.sh "SELECT ..."   (SQL Iceberg dans le conteneur Spark)
docker exec spark /opt/spark/bin/spark-sql --master 'local[1]' --driver-memory 512m \
  --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 \
  --conf spark.jars.ivy=/ivy \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lake.type=hadoop \
  --conf spark.sql.catalog.lake.warehouse=/data/warehouse \
  --conf spark.sql.session.timeZone=UTC \
  -e "$1" 2>/dev/null
