"""Contrôle qualité BLOQUANT : code de sortie 1 si une règle échoue -> Airflow arrête le DAG."""
import sys

from pyspark.sql import functions as F

from common import get_spark, lire_jour

SEUIL_REJET = 0.02

jour = lire_jour()
spark = get_spark("paytanja-controle-qualite")


def portee(df):
    return df.filter(F.to_date("event_time") == F.lit(jour).cast("date")) if jour else df


n_b = portee(spark.table("lake.bronze.transactions")).count()
silver = portee(spark.table("lake.silver.transactions"))
n_s = silver.count()
st = silver.agg(
    F.sum(F.when(F.col("tx_id").isNull() | F.col("carte_id").isNull()
                 | F.col("event_time").isNull() | F.col("montant").isNull(), 1).otherwise(0)).alias("nulls"),
    F.countDistinct("tx_id").alias("distincts"),
    F.sum(F.when(F.col("montant") <= 0, 1).otherwise(0)).alias("invalides")).collect()[0]
nulls, distincts, invalides = (st["nulls"] or 0), st["distincts"], (st["invalides"] or 0)
taux_rejet = (n_b - n_s) / n_b if n_b else 1.0

controles = [
    ("Silver non vide", n_s > 0, f"{n_s} lignes"),
    ("Aucune valeur nulle sur les colonnes clés", nulls == 0, f"{nulls} nulles"),
    ("Pas de doublon sur tx_id", n_s == distincts, f"{n_s - distincts} doublons"),
    ("Montants strictement positifs", invalides == 0, f"{invalides} invalides"),
    (f"Taux de rejet Bronze->Silver <= {SEUIL_REJET:.0%}", taux_rejet <= SEUIL_REJET, f"{taux_rejet:.2%}"),
]
echecs = 0
for nom, ok, detail in controles:
    print(f">> {'PASS' if ok else 'FAIL'} | {nom} | {detail}")
    echecs += 0 if ok else 1
print(f">> Contrôle qualité : {'ÉCHEC, DAG BLOQUÉ' if echecs else 'OK'}")
sys.exit(1 if echecs else 0)
