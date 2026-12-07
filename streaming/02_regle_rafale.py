"""Règle 'rafale' : plus de 5 transactions d'une même carte en 1 minute (event time)."""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

BOOTSTRAP = "kafka-1:19092,kafka-2:19092,kafka-3:19092"
SEUIL = 5  # alerte si nb_tx > 5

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
         .appName("paytanja-rafale")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

brut = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", "transactions")
        .option("startingOffsets", "latest")
        .load())

tx = (brut.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("t"))
          .select("t.*")
          .withColumn("event_time", F.to_timestamp("event_time")))

# Règle : comptage par carte sur une fenêtre glissante de 1 min (pas de 10 s)
rafales = (tx.withWatermark("event_time", "30 seconds")
             .groupBy(F.window("event_time", "1 minute", "10 seconds"), "carte_id")
             .agg(F.count("*").alias("nb_tx"),
                  F.max_by("tx_id", "event_time").alias("tx_id"),
                  F.max("event_time").alias("derniere_tx"))
             .filter(F.col("nb_tx") > SEUIL))


def publier_alertes(df, batch_id):
    df.persist()  # évite de recalculer le batch à chaque action
    n = df.count()
    print(f"[batch {batch_id}] lignes d'alerte : {n}", flush=True)
    if n == 0:
        df.unpersist()
        return
    # Une même transaction est vue par plusieurs fenêtres glissantes : une seule alerte par tx_id
    uniques = (df.groupBy("carte_id", "tx_id")
                 .agg(F.max("nb_tx").alias("nb_tx"),
                      F.max("derniere_tx").alias("derniere_tx")))
    uniques.show(truncate=False)

    alertes = uniques.select(
        F.col("tx_id").alias("key"),
        F.to_json(F.struct(
            F.col("tx_id"),
            F.col("carte_id"),
            F.lit("rafale").alias("regle"),
            F.lit(1.0).alias("score"),
            F.col("nb_tx"),
            F.col("derniere_tx").alias("event_time"),
            F.current_timestamp().alias("alerte_time"),
        )).alias("value"))

    (alertes.write.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("kafka.acks", "all")
            .option("topic", "alertes")
            .save())
    df.unpersist()


requete = (rafales.writeStream
           .outputMode("update")
           .foreachBatch(publier_alertes)
           .trigger(processingTime="2 seconds")
           .start())
requete.awaitTermination()
