"""Silver -> Gold : KPIs par jour et par ville + moyenne par carte. Idempotent."""
from pyspark.sql import functions as F

from common import get_spark, lire_jour

jour = lire_jour()
spark = get_spark("paytanja-silver-gold")

spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")
spark.sql("""CREATE TABLE IF NOT EXISTS lake.gold.kpis_jour_ville (
    jour DATE, ville STRING, nb_transactions BIGINT, montant_total DOUBLE,
    nb_alertes_rafale BIGINT, nb_alertes_montant BIGINT)
    USING iceberg PARTITIONED BY (jour)""")
spark.sql("""CREATE TABLE IF NOT EXISTS lake.gold.moyennes_par_carte (
    carte_id STRING, moyenne DOUBLE, nb_tx BIGINT) USING iceberg""")

silver = spark.table("lake.silver.transactions")
silver_jour = silver.filter(F.col("jour") == F.lit(jour).cast("date")) if jour else silver

# KPIs transactions
kpi_tx = (silver_jour.groupBy("jour", "ville")
          .agg(F.count("*").alias("nb_transactions"),
               F.round(F.sum("montant"), 2).alias("montant_total")))

# Alertes par règle, rattachées au jour et à la ville de la transaction alertée
alertes = spark.table("lake.bronze.alertes").select("tx_id", "regle").dropDuplicates(["tx_id", "regle"])
kpi_al = (alertes.join(silver_jour.select("tx_id", "jour", "ville"), "tx_id")
          .groupBy("jour", "ville")
          .agg(F.sum(F.when(F.col("regle") == "rafale", 1).otherwise(0)).alias("nb_alertes_rafale"),
               F.sum(F.when(F.col("regle") == "montant_anormal", 1).otherwise(0)).alias("nb_alertes_montant")))

kpi = (kpi_tx.join(kpi_al, ["jour", "ville"], "left")
       .fillna(0, subset=["nb_alertes_rafale", "nb_alertes_montant"])
       .select("jour", "ville", "nb_transactions", "montant_total",
               "nb_alertes_rafale", "nb_alertes_montant"))
kpi.writeTo("lake.gold.kpis_jour_ville").overwritePartitions()

# Moyenne par carte (sur tout l'historique Silver) : table lue par la règle « montant anormal »
moyennes = (silver.groupBy("carte_id")
            .agg(F.round(F.avg("montant"), 2).alias("moyenne"), F.count("*").alias("nb_tx")))
moyennes.writeTo("lake.gold.moyennes_par_carte").overwrite(F.lit(True))

print(f">> Silver->Gold (jour={jour or 'tous'}) : {kpi.count()} lignes KPI, {moyennes.count()} cartes")
