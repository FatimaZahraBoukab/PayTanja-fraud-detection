"""Évaluation : précision et rappel des règles, calculés sur Silver avec fraude_injectee."""
import argparse

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common import get_spark

p = argparse.ArgumentParser()
p.add_argument("--depuis", required=True, help="UTC 'AAAA-MM-JJ HH:MM:SS' : début de la période de test")
depuis = p.parse_args().depuis

spark = get_spark("paytanja-evaluation")
D = F.lit(depuis).cast("timestamp")

silver = spark.table("lake.silver.transactions")
test = silver.filter(F.col("event_time") >= D).persist()
ref = silver.filter(F.col("event_time") < D).persist()
al = spark.table("lake.silver.alertes").filter(F.col("event_time") >= D).persist()


def ratio(a, b):
    return a / b if b else None


def pct(x):
    return "n/a" if x is None else f"{100 * x:.1f} %"


n_test, n_ref = test.count(), ref.count()
n_cartes_ref = ref.select("carte_id").distinct().count()
n_pollu = ref.filter(F.col("fraude_injectee") == "montant_anormal").select("carte_id").distinct().count()
print(f">> Test depuis {depuis} UTC : {n_test} transactions | référence (avant) : {n_ref} transactions, {n_cartes_ref} cartes")
print(f">> Pollution de la référence : {n_pollu}/{n_cartes_ref} cartes ({pct(ratio(n_pollu, n_cartes_ref))}) "
      f"ont une fraude « montant » dans leur historique")

# ---------------- Règle montant anormal (par transaction) ----------------
n_pos = test.filter(F.col("fraude_injectee") == "montant_anormal").count()
alerted = test.join(al.filter(F.col("regle") == "montant_anormal").select("tx_id").distinct(), "tx_id")
n_alert = alerted.count()
tp = alerted.filter(F.col("fraude_injectee") == "montant_anormal").count()
print(f">> MONTANT (déployée, facteur 10) : fraudes injectées={n_pos} alertes={n_alert} vrais positifs={tp} "
      f"| précision={pct(ratio(tp, n_alert))} rappel={pct(ratio(tp, n_pos))}")

# ---------------- Règle rafale (rappel par rafale, précision par alerte) ----------------
lab = test.filter(F.col("fraude_injectee") == "rafale").select("carte_id", "event_time")
w = Window.partitionBy("carte_id").orderBy("event_time")
lab = (lab.withColumn("prev", F.lag("event_time").over(w))
          .withColumn("nouveau", F.when(F.col("prev").isNull()
                      | ((F.unix_timestamp("event_time") - F.unix_timestamp("prev")) > 60), 1).otherwise(0))
          .withColumn("burst_id", F.sum("nouveau").over(w)))
events = (lab.groupBy("carte_id", "burst_id")
             .agg(F.min("event_time").alias("t0"), F.max("event_time").alias("t1"))).persist()
n_events = events.count()
al_r = al.filter(F.col("regle") == "rafale").select("tx_id", "carte_id", "event_time").distinct().persist()
n_alert_r = al_r.count()
a, e = al_r.alias("a"), events.alias("e")
match = a.join(e, (F.col("a.carte_id") == F.col("e.carte_id"))
               & (F.col("a.event_time") >= F.col("e.t0"))
               & (F.col("a.event_time") <= F.col("e.t1") + F.expr("INTERVAL 60 SECONDS")))
tp_r = match.select("a.tx_id").distinct().count()
detectes = match.select("e.carte_id", "e.burst_id").distinct().count()
print(f">> RAFALE (seuil > 5 en 1 min) : rafales injectées={n_events} détectées={detectes} alertes={n_alert_r} "
      f"alertes justes={tp_r} | précision (par alerte)={pct(ratio(tp_r, n_alert_r))} "
      f"rappel (par rafale)={pct(ratio(detectes, n_events))} | alertes par rafale détectée={ratio(tp_r, detectes) or 0:.2f}")

# ---------------- Sensibilité de la règle montant (références x facteurs) ----------------
cmp = test.select("tx_id", "carte_id", "montant", "fraude_injectee").persist()
propres = ref.filter(F.col("fraude_injectee").isNull() | (F.col("fraude_injectee") != "montant_anormal"))
refs = [
    ("moyenne (déployée)", ref.groupBy("carte_id").agg(F.avg("montant").alias("m"))),
    ("moyenne hors fraudes (oracle)", propres.groupBy("carte_id").agg(F.avg("montant").alias("m"))),
    ("médiane", ref.groupBy("carte_id").agg(F.percentile_approx("montant", 0.5).alias("m"))),
]
print(">> SENSIBILITÉ montant : référence | facteur | alertes | précision | rappel")
for nom, r in refs:
    r = F.broadcast(r)
    for facteur in (5, 10, 15):
        pred = cmp.join(r, "carte_id").filter(F.col("montant") > facteur * F.col("m"))
        n_p = pred.count()
        t = pred.filter(F.col("fraude_injectee") == "montant_anormal").count()
        print(f">>   {nom} | x{facteur} | {n_p} | {pct(ratio(t, n_p))} | {pct(ratio(t, n_pos))}")

# ---------------- Latence des alertes ----------------
lat = al.withColumn("d", F.expr("(unix_millis(alerte_time) - unix_millis(event_time)) / 1000.0"))
print(">> LATENCE (s) : règle | alertes | min | moy | p95 | max | % > 5 s")
for r in (lat.groupBy("regle")
             .agg(F.count("*").alias("n"), F.round(F.min("d"), 2).alias("mn"), F.round(F.avg("d"), 2).alias("moy"),
                  F.round(F.percentile_approx("d", 0.95), 2).alias("p95"), F.round(F.max("d"), 2).alias("mx"),
                  F.round(100 * F.avg(F.when(F.col("d") > 5, 1).otherwise(0)), 1).alias("sup5"))
             .collect()):
    print(f">>   {r['regle']} | {r['n']} | {r['mn']} | {r['moy']} | {r['p95']} | {r['mx']} | {r['sup5']} %")

# ---------------- Règle commerçant à risque (bonus) ----------------
n_pos_c = test.filter(F.col("fraude_injectee") == "commercant_risque").count()
alerted_c = test.join(al.filter(F.col("regle") == "commercant_risque").select("tx_id").distinct(), "tx_id")
n_alert_c = alerted_c.count()
tp_c = alerted_c.filter(F.col("fraude_injectee") == "commercant_risque").count()
print(f">> COMMERCANT À RISQUE : fraudes injectées={n_pos_c} alertes={n_alert_c} vrais positifs={tp_c} "
      f"| précision={pct(ratio(tp_c, n_alert_c))} rappel={pct(ratio(tp_c, n_pos_c))}")
