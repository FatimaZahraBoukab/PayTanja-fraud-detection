"""Étape 1 : lire le topic 'transactions', parser le JSON, afficher dans la console."""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

BOOTSTRAP = "kafka-1:19092,kafka-2:19092,kafka-3:19092"

# Schéma du JSON envoyé par le producteur (Kafka ne stocke que des octets).
SCHEMA = StructType([
    StructField("tx_id", StringType()),
    StructField("carte_id", StringType()),
    StructField("marchand_id", StringType()),
    StructField("ville", StringType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
    StructField("montant", DoubleType()),
    StructField("devise", StringType()),
    StructField("event_time", StringType()),
    StructField("fraude_injectee", StringType()),
])

spark = (SparkSession.builder
         .appName("paytanja-lecture")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "6")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# 1) Lecture du flux Kafka : chaque ligne a key, value (octets), partition, offset, timestamp...
brut = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", "transactions")
        .option("startingOffsets", "latest")
        .load())

# 2) value (octets) -> texte -> JSON -> colonnes typées ; event_time devient un vrai timestamp
tx = (brut.select(from_json(col("value").cast("string"), SCHEMA).alias("t"))
          .select("t.*")
          .withColumn("event_time", to_timestamp("event_time")))

tx.printSchema()

# 3) Affichage console, un micro-batch toutes les 2 secondes
requete = (tx.select("tx_id", "carte_id", "ville", "montant", "event_time", "fraude_injectee")
           .writeStream.format("console")
           .outputMode("append")
           .option("truncate", "false")
           .option("numRows", 8)
           .trigger(processingTime="2 seconds")
           .start())
requete.awaitTermination()
