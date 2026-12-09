"""Batch provisoire : moyenne des montants par carte, calculée sur l'historique du topic Kafka.
Remplacé plus tard par la table Gold produite par Airflow."""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

BOOTSTRAP = "kafka-1:19092,kafka-2:19092,kafka-3:19092"
SORTIE = "/data/gold/moyennes_par_carte"

SCHEMA = StructType([
    StructField("tx_id", StringType()),
    StructField("carte_id", StringType()),
    StructField("montant", DoubleType()),
])

spark = SparkSession.builder.appName("paytanja-moyennes").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Lecture BATCH (spark.read, pas readStream) de tout l'historique du topic
brut = (spark.read.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", "transactions")
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load())

tx = (brut.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("t"))
          .select("t.*")
          .filter(F.col("carte_id").rlike("^C[0-9]{4}$")))   # cartes réelles seulement (pas CTEST...)

moyennes = (tx.groupBy("carte_id")
              .agg(F.round(F.avg("montant"), 2).alias("moyenne"),
                   F.count("*").alias("nb_tx")))

moyennes.write.mode("overwrite").parquet(SORTIE)

print("cartes :", moyennes.count())
moyennes.orderBy("carte_id").show(8, truncate=False)
