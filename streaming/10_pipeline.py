"""Pipeline PayTanja : 4 requêtes streaming dans une seule application Spark."""
from decimal import Decimal

from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

BOOTSTRAP = "kafka-1:19092,kafka-2:19092,kafka-3:19092"
CKPT = "/data/checkpoints"
TABLE_MOYENNES = "/data/gold/moyennes_par_carte"
SEUIL_RAFALE = 5
FACTEUR_MONTANT = 10.0

SCHEMA_TX = StructType([
    StructField("tx_id", StringType()), StructField("carte_id", StringType()),
    StructField("marchand_id", StringType()), StructField("ville", StringType()),
    StructField("lat", DoubleType()), StructField("lon", DoubleType()),
    StructField("montant", DoubleType()), StructField("devise", StringType()),
    StructField("event_time", StringType()), StructField("fraude_injectee", StringType()),
])
SCHEMA_ALERTE = StructType([
    StructField("tx_id", StringType()), StructField("carte_id", StringType()),
    StructField("regle", StringType()), StructField("score", DoubleType()),
    StructField("event_time", StringType()), StructField("alerte_time", StringType()),
])

spark = (SparkSession.builder.appName("paytanja-pipeline")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.lake.type", "hadoop")
         .config("spark.sql.catalog.lake.warehouse", "/data/warehouse")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# ---------- Tables Iceberg (créées si absentes) ----------
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
spark.sql("""CREATE TABLE IF NOT EXISTS lake.bronze.transactions (
    tx_id STRING, carte_id STRING, marchand_id STRING, ville STRING,
    lat DOUBLE, lon DOUBLE, montant DOUBLE, devise STRING,
    event_time TIMESTAMP, fraude_injectee STRING, ingest_time TIMESTAMP)
    USING iceberg PARTITIONED BY (days(event_time))""")
spark.sql("""CREATE TABLE IF NOT EXISTS lake.bronze.alertes (
    tx_id STRING, carte_id STRING, regle STRING, score DOUBLE,
    event_time TIMESTAMP, alerte_time TIMESTAMP)
    USING iceberg PARTITIONED BY (days(event_time))""")


# ---------- Utilitaires ----------
def source(topic):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("subscribe", topic)
            .option("startingOffsets", "latest")
            .option("failOnDataLoss", "false")
            .load())


def parse_tx(brut):
    return (brut.select(F.from_json(F.col("value").cast("string"), SCHEMA_TX).alias("t"))
                .select("t.*")
                .withColumn("event_time", F.to_timestamp("event_time"))
                .filter(F.col("tx_id").isNotNull() & F.col("carte_id").isNotNull()
                        & F.col("event_time").isNotNull() & F.col("montant").isNotNull()))


def publier_kafka(alertes):
    """alertes : DataFrame (key, value) -> topic 'alertes'."""
    (alertes.write.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("kafka.acks", "all")
            .option("topic", "alertes")
            .save())


_cass = {}


def cassandra():
    if not _cass:
        session = Cluster(["cassandra-1"]).connect("paytanja")
        _cass["session"] = session
        _cass["stmt"] = session.prepare(
            "INSERT INTO transactions_par_carte "
            "(carte_id, event_time, tx_id, marchand_id, ville, montant) VALUES (?, ?, ?, ?, ?, ?)")
    return _cass["session"], _cass["stmt"]


# ---------- Requête 1 : service (Cassandra) + règle montant anormal ----------
def batch_service(df, batch_id):
    df.persist()
    lignes = df.select("carte_id", "event_time", "tx_id", "marchand_id", "ville", "montant").collect()
    if lignes:
        session, stmt = cassandra()
        args = [(r.carte_id, r.event_time, r.tx_id, r.marchand_id, r.ville, Decimal(str(r.montant)))
                for r in lignes]
        res = execute_concurrent_with_args(session, stmt, args, concurrency=50, raise_on_first_error=False)
        echecs = sum(1 for ok, _ in res if not ok)
        if echecs:   # on échoue volontairement : Spark rejouera le batch (upsert idempotent)
            raise RuntimeError(f"{echecs} écritures Cassandra en échec")

    # La table de moyennes est relue à chaque batch : une mise à jour nocturne est vue sans redémarrage
    try:
        moyennes = spark.table("lake.gold.moyennes_par_carte").select("carte_id", "moyenne")
    except Exception:   # Gold pas encore créé (jour 0) : pas de référence, donc pas d'alerte montant
        moyennes = spark.createDataFrame([], "carte_id string, moyenne double")
    suspects = (df.join(F.broadcast(moyennes), "carte_id", "left")
                  .filter(F.col("moyenne").isNotNull()
                          & (F.col("montant") > F.lit(FACTEUR_MONTANT) * F.col("moyenne"))))
    suspects.persist()
    nb = suspects.count()
    if nb:
        publier_kafka(suspects.select(
            F.col("tx_id").alias("key"),
            F.to_json(F.struct(
                F.col("tx_id"), F.col("carte_id"),
                F.lit("montant_anormal").alias("regle"), F.lit(1.0).alias("score"),
                F.col("montant"), F.col("moyenne"), F.col("event_time"),
                F.current_timestamp().alias("alerte_time"))).alias("value")))
    # Règle bonus : commerçant à risque (liste de surveillance relue à chaque batch)
    try:
        liste = spark.table("lake.ref.commercants_surveilles").select("marchand_id")
    except Exception:   # table absente : pas de liste, donc pas d'alerte
        liste = spark.createDataFrame([], "marchand_id string")
    risque = df.join(F.broadcast(liste), "marchand_id", "left_semi")
    nb_r = risque.count()
    if nb_r:
        publier_kafka(risque.select(
            F.col("tx_id").alias("key"),
            F.to_json(F.struct(
                F.col("tx_id"), F.col("carte_id"),
                F.lit("commercant_risque").alias("regle"), F.lit(1.0).alias("score"),
                F.col("marchand_id"), F.col("montant"), F.col("event_time"),
                F.current_timestamp().alias("alerte_time"))).alias("value")))
    print(f"[service {batch_id}] {len(lignes)} tx -> Cassandra | {nb} alerte(s) montant | {nb_r} alerte(s) commercant", flush=True)
    suspects.unpersist()
    df.unpersist()


# ---------- Requête 2 : règle rafale (fenêtre glissante + watermark) ----------
rafales = (parse_tx(source("transactions"))
           .withWatermark("event_time", "30 seconds")
           .groupBy(F.window("event_time", "1 minute", "10 seconds"), "carte_id")
           .agg(F.count("*").alias("nb_tx"),
                F.max_by("tx_id", "event_time").alias("tx_id"),
                F.max("event_time").alias("derniere_tx"))
           .filter(F.col("nb_tx") > SEUIL_RAFALE))


def batch_rafale(df, batch_id):
    df.persist()
    n = df.count()
    if n:
        uniques = (df.groupBy("carte_id", "tx_id")
                     .agg(F.max("nb_tx").alias("nb_tx"), F.max("derniere_tx").alias("derniere_tx")))
        publier_kafka(uniques.select(
            F.col("tx_id").alias("key"),
            F.to_json(F.struct(
                F.col("tx_id"), F.col("carte_id"),
                F.lit("rafale").alias("regle"), F.lit(1.0).alias("score"),
                F.col("nb_tx"), F.col("derniere_tx").alias("event_time"),
                F.current_timestamp().alias("alerte_time"))).alias("value")))
    print(f"[rafale {batch_id}] {n} fenêtre(s) en alerte", flush=True)
    df.unpersist()


# ---------- Requête 3 : Bronze transactions (MERGE sans doublon) ----------
def batch_bronze(df, batch_id):
    lot = (df.dropDuplicates(["tx_id"])
             .withColumn("ingest_time", F.current_timestamp())
             .select("tx_id", "carte_id", "marchand_id", "ville", "lat", "lon",
                     "montant", "devise", "event_time", "fraude_injectee", "ingest_time"))
    lot.createOrReplaceTempView("lot_tx")
    df.sparkSession.sql("""MERGE INTO lake.bronze.transactions t USING lot_tx s
                           ON t.tx_id = s.tx_id
                           WHEN NOT MATCHED THEN INSERT *""")
    print(f"[bronze {batch_id}] batch fusionné", flush=True)


# ---------- Requête 4 : Bronze alertes (lues depuis le topic 'alertes') ----------
alertes_stream = (source("alertes")
                  .select(F.from_json(F.col("value").cast("string"), SCHEMA_ALERTE).alias("a"))
                  .select("a.*")
                  .withColumn("event_time", F.to_timestamp("event_time"))
                  .withColumn("alerte_time", F.to_timestamp("alerte_time"))
                  .filter(F.col("tx_id").isNotNull() & F.col("regle").isNotNull()
                          & F.col("event_time").isNotNull()))


def batch_alertes(df, batch_id):
    lot = df.dropDuplicates(["tx_id", "regle"]).select(
        "tx_id", "carte_id", "regle", "score", "event_time", "alerte_time")
    lot.createOrReplaceTempView("lot_alertes")
    df.sparkSession.sql("""MERGE INTO lake.bronze.alertes t USING lot_alertes s
                           ON t.tx_id = s.tx_id AND t.regle = s.regle
                           WHEN NOT MATCHED THEN INSERT *""")
    print(f"[alertes_bronze {batch_id}] batch fusionné", flush=True)


# ---------- Démarrage ----------
tx = parse_tx(source("transactions"))
requetes = [
    tx.writeStream.foreachBatch(batch_service)
      .option("checkpointLocation", f"{CKPT}/service").trigger(processingTime="2 seconds").start(),
    rafales.writeStream.outputMode("update").foreachBatch(batch_rafale)
      .option("checkpointLocation", f"{CKPT}/rafale").trigger(processingTime="2 seconds").start(),
    parse_tx(source("transactions")).writeStream.foreachBatch(batch_bronze)
      .option("checkpointLocation", f"{CKPT}/bronze").trigger(processingTime="10 seconds").start(),
    alertes_stream.writeStream.foreachBatch(batch_alertes)
      .option("checkpointLocation", f"{CKPT}/alertes_bronze").trigger(processingTime="10 seconds").start(),
]
print("Pipeline démarré : 4 requêtes actives.", flush=True)
spark.streams.awaitAnyTermination()
