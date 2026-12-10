"""Service : écrit chaque transaction dans Cassandra (table transactions_par_carte)."""
from decimal import Decimal

from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

BOOTSTRAP = "kafka-1:19092,kafka-2:19092,kafka-3:19092"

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
         .appName("paytanja-cassandra")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

_etat = {}


def cassandra():
    """Connexion et requête préparée créées une seule fois, puis réutilisées."""
    if not _etat:
        cluster = Cluster(["cassandra-1"])
        session = cluster.connect("paytanja")
        _etat["session"] = session
        _etat["stmt"] = session.prepare(
            "INSERT INTO transactions_par_carte "
            "(carte_id, event_time, tx_id, marchand_id, ville, montant) "
            "VALUES (?, ?, ?, ?, ?, ?)")
    return _etat["session"], _etat["stmt"]


brut = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", "transactions")
        .option("startingOffsets", "latest")
        .load())

tx = (brut.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("t"))
          .select("t.*")
          .withColumn("event_time", F.to_timestamp("event_time"))
          .filter(F.col("carte_id").isNotNull() & F.col("event_time").isNotNull()))


def ecrire_cassandra(df, batch_id):
    lignes = df.select("carte_id", "event_time", "tx_id", "marchand_id", "ville", "montant").collect()
    if not lignes:
        return
    session, stmt = cassandra()
    args = [(r.carte_id, r.event_time, r.tx_id, r.marchand_id, r.ville, Decimal(str(r.montant)))
            for r in lignes]
    resultats = execute_concurrent_with_args(session, stmt, args, concurrency=50,
                                             raise_on_first_error=False)
    echecs = sum(1 for ok, _ in resultats if not ok)
    print(f"[batch {batch_id}] {len(lignes)} lignes -> Cassandra (échecs : {echecs})", flush=True)


requete = (tx.writeStream
           .foreachBatch(ecrire_cassandra)
           .trigger(processingTime="2 seconds")
           .start())
requete.awaitTermination()
