"""Fonctions communes aux jobs batch : session Spark avec catalogue Iceberg."""
import argparse

from pyspark.sql import SparkSession


def get_spark(nom):
    spark = (SparkSession.builder.appName(nom)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
             .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
             .config("spark.sql.catalog.lake.type", "hadoop")
             .config("spark.sql.catalog.lake.warehouse", "/data/warehouse")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def lire_jour():
    """--jour AAAA-MM-JJ ; vide = tous les jours présents dans Bronze."""
    p = argparse.ArgumentParser()
    p.add_argument("--jour", default="")
    jour = p.parse_args().jour.strip()
    return "" if jour.lower() in ("tous", "all") else jour
