#!/usr/bin/env bash
# Crée (ou réinitialise) la liste de surveillance des commerçants dans Iceberg.
cd "$(dirname "$0")/.." || exit 1
./scripts/sql.sh "CREATE NAMESPACE IF NOT EXISTS lake.ref"
./scripts/sql.sh "CREATE TABLE IF NOT EXISTS lake.ref.commercants_surveilles (marchand_id STRING, motif STRING) USING iceberg"
./scripts/sql.sh "INSERT OVERWRITE lake.ref.commercants_surveilles VALUES ('M096','liste interne'),('M097','liste interne'),('M098','liste interne'),('M099','liste interne'),('M100','liste interne')"
