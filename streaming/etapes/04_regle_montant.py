"""Règle 'montant anormal' : montant > 10 x moyenne de la carte (jointure flux-table statique)."""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

BOOTSTRAP = "kafka-1:19092,kafka-2:19092,kafka-3:19092"
TABLE_MOYENNES = "/data/gold/moyennes_par_carte"
FACTEUR = 10.0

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
         .appName("paytanja-montant")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# Table STATIQUE : lue une seule fois, au démarrage du job
moyennes = spark.read.parquet(TABLE_MOYENNES).select("carte_id", "moyenne")

# Flux de transactions
brut = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", "transactions")
        .option("startingOffsets", "latest")
        .load())

tx = (brut.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("t"))
          .select("t.*")
          .withColumn("event_time", F.to_timestamp("event_time")))

# Jointure flux-table statique : chaque transaction reçoit la moyenne de sa carte.
# 'left' : une carte inconnue donne moyenne = null, donc pas d'alerte (pas de référence).
suspects = (tx.join(F.broadcast(moyennes), "carte_id", "left")
              .filter(F.col("moyenne").isNotNull()
                      & (F.col("montant") > F.lit(FACTEUR) * F.col("moyenne"))))


def publier_alertes(df, batch_id):
    df.persist()
    n = df.count()
    print(f"[batch {batch_id}] alertes montant anormal : {n}", flush=True)
    if n == 0:
        df.unpersist()
        return
    df.select("carte_id", "tx_id", "montant", "moyenne", "event_time").show(truncate=False)

    alertes = df.select(
        F.col("tx_id").alias("key"),
        F.to_json(F.struct(
            F.col("tx_id"),
            F.col("carte_id"),
            F.lit("montant_anormal").alias("regle"),
            F.lit(1.0).alias("score"),
            F.col("montant"),
            F.col("moyenne"),
            F.col("event_time"),
            F.current_timestamp().alias("alerte_time"),
        )).alias("value"))

    (alertes.write.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("kafka.acks", "all")
            .option("topic", "alertes")
            .save())
    df.unpersist()


requete = (suspects.writeStream
           .outputMode("append")
           .foreachBatch(publier_alertes)
           .trigger(processingTime="2 seconds")
           .start())
requete.awaitTermination()
