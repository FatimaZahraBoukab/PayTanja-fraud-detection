"""Vérifie perte et doublons : topic Kafka (source de vérité) comparé à Bronze."""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

BOOTSTRAP = "kafka-1:19092,kafka-2:19092,kafka-3:19092"

spark = (SparkSession.builder.appName("paytanja-verif")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.lake.type", "hadoop")
         .config("spark.sql.catalog.lake.warehouse", "/data/warehouse")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

bronze = spark.table("lake.bronze.transactions")
debut = bronze.agg(F.min("event_time").alias("debut"))   # on compare à partir de la 1re ligne de Bronze

kafka = (spark.read.format("kafka")
         .option("kafka.bootstrap.servers", BOOTSTRAP).option("subscribe", "transactions")
         .option("startingOffsets", "earliest").option("endingOffsets", "latest").load()
         .select(F.from_json(F.col("value").cast("string"),
                             StructType([StructField("tx_id", StringType()),
                                         StructField("event_time", StringType())])).alias("t"))
         .select("t.*")
         .withColumn("event_time", F.to_timestamp("event_time"))
         .filter(F.col("tx_id").isNotNull())
         .crossJoin(debut)
         .filter(F.col("event_time") >= F.col("debut"))
         .select("tx_id").distinct())

n_kafka = kafka.count()
manquantes = kafka.join(bronze.select("tx_id").distinct(), "tx_id", "left_anti").count()
n_bronze = bronze.count()
distincts = bronze.select("tx_id").distinct().count()

print(f">> Kafka (depuis la 1re ligne de Bronze) : {n_kafka} transactions distinctes")
print(f">> Bronze : {n_bronze} lignes, {distincts} tx_id distincts")
print(f">> PERTES (dans Kafka, absentes de Bronze) : {manquantes}")
print(f">> DOUBLONS dans Bronze : {n_bronze - distincts}")
