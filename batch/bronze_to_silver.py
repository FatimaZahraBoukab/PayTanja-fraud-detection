"""Bronze -> Silver : nettoyage, typage, dédoublonnage. Idempotent (overwritePartitions)."""
from pyspark.sql import functions as F

from common import get_spark, lire_jour

VILLES = ["Tanger", "Casablanca", "Rabat", "Marrakech", "Fes", "Agadir"]

jour = lire_jour()
spark = get_spark("paytanja-bronze-silver")

spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
spark.sql("""CREATE TABLE IF NOT EXISTS lake.silver.transactions (
    tx_id STRING, carte_id STRING, marchand_id STRING, ville STRING, montant DOUBLE,
    event_time TIMESTAMP, jour DATE, fraude_injectee STRING)
    USING iceberg PARTITIONED BY (days(event_time))""")

bronze = spark.table("lake.bronze.transactions")
if jour:
    bronze = bronze.filter(F.to_date("event_time") == F.lit(jour).cast("date"))
bronze.persist()
n_bronze = bronze.count()

valide = (F.col("carte_id").rlike("^(C[0-9]{4}|P[0-9a-f]{16})$")      # exclut les cartes de test (CTEST, CPOS...)
          & (F.col("montant") > 0)
          & F.col("ville").isin(VILLES)
          & (F.col("devise") == "MAD"))

silver = (bronze.filter(valide)
          .dropDuplicates(["tx_id"])
          .select("tx_id", "carte_id", "marchand_id", "ville", "montant", "event_time",
                  F.to_date("event_time").alias("jour"), "fraude_injectee"))
silver.persist()
n_silver = silver.count()

silver.writeTo("lake.silver.transactions").overwritePartitions()
print(f">> Bronze->Silver (jour={jour or 'tous'}) : bronze={n_bronze} silver={n_silver} rejetées={n_bronze - n_silver}")

# ---- Alertes : Bronze -> Silver (dédoublonnées, uniquement sur des transactions présentes dans Silver) ----
spark.sql("""CREATE TABLE IF NOT EXISTS lake.silver.alertes (
    tx_id STRING, carte_id STRING, regle STRING, score DOUBLE,
    event_time TIMESTAMP, alerte_time TIMESTAMP)
    USING iceberg PARTITIONED BY (days(event_time))""")
alertes_b = spark.table("lake.bronze.alertes")
if jour:
    alertes_b = alertes_b.filter(F.to_date("event_time") == F.lit(jour).cast("date"))
silver_al = (alertes_b.dropDuplicates(["tx_id", "regle"])
             .join(silver.select("tx_id"), "tx_id", "left_semi")
             .select("tx_id", "carte_id", "regle", "score", "event_time", "alerte_time"))
silver_al.writeTo("lake.silver.alertes").overwritePartitions()
print(f">> Bronze->Silver alertes (jour={jour or 'tous'}) : {silver_al.count()} alertes")
