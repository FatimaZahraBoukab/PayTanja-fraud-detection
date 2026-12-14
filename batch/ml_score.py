"""Bonus MLlib : score de fraude appris (forêt aléatoire) sur Silver, comparé aux règles."""
import argparse

from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common import get_spark

p = argparse.ArgumentParser()
p.add_argument("--depuis", required=True, help="UTC 'AAAA-MM-JJ HH:MM:SS' : début de la période de test")
depuis = p.parse_args().depuis

spark = get_spark("paytanja-ml")
D = F.lit(depuis).cast("timestamp")
silver = spark.table("lake.silver.transactions")

try:
    surveilles = [r[0] for r in spark.table("lake.ref.commercants_surveilles").collect()]
except Exception:
    surveilles = []

# ---- Caractéristiques (aucune n'utilise fraude_injectee) ----
ref = (silver.filter(F.col("event_time") < D)
       .groupBy("carte_id").agg(F.percentile_approx("montant", 0.5).alias("med_ref")))
w60 = Window.partitionBy("carte_id").orderBy("ts_ms").rangeBetween(-60000, 0)
est_surveille = F.col("marchand_id").isin(surveilles) if surveilles else F.lit(False)
data = (silver.withColumn("ts_ms", F.expr("unix_millis(event_time)"))
        .withColumn("nb_tx_60s", F.count("*").over(w60).cast("double"))
        .join(ref, "carte_id", "left")
        .withColumn("ratio", F.when(F.col("med_ref") > 0, F.col("montant") / F.col("med_ref")).otherwise(F.lit(1.0)))
        .withColumn("marchand_surveille", est_surveille.cast("double"))
        .withColumn("label", F.when(F.col("fraude_injectee").isNotNull(), 1.0).otherwise(0.0))
        .persist())
train = data.filter(F.col("event_time") < D)
test = data.filter(F.col("event_time") >= D)
n_train, n_test = train.count(), test.count()
pos_train = train.filter("label = 1").count()
pos_test = test.filter("label = 1").count()
print(f">> Entraînement : {n_train} transactions ({pos_train} frauduleuses) | Test : {n_test} ({pos_test} frauduleuses)")

# ---- Modèle ----
feats = ["montant", "ratio", "nb_tx_60s", "marchand_surveille"]
pipe = Pipeline(stages=[
    VectorAssembler(inputCols=feats, outputCol="features"),
    RandomForestClassifier(labelCol="label", featuresCol="features", numTrees=80, maxDepth=6, seed=7)])
model = pipe.fit(train)
pred = (model.transform(test)
        .withColumn("score", vector_to_array("probability")[1])
        .join(spark.table("lake.silver.alertes").select("tx_id").distinct()
              .withColumn("alerte_regle", F.lit(1.0)), "tx_id", "left")
        .fillna(0.0, subset=["alerte_regle"])
        .persist())


def pct(x):
    return "n/a" if x is None else f"{100 * x:.1f} %"


def pr(df, col, seuil=None):
    flag = (F.col(col) >= seuil) if seuil is not None else (F.col(col) == 1)
    tp = df.filter(flag & (F.col("label") == 1)).count()
    fp = df.filter(flag & (F.col("label") == 0)).count()
    fn = df.filter(~flag & (F.col("label") == 1)).count()
    return (tp / (tp + fp) if tp + fp else None), (tp / (tp + fn) if tp + fn else None)


auc_roc = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC").evaluate(pred)
auc_pr = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderPR").evaluate(pred)
print(f">> MODÈLE : AUC-ROC={auc_roc:.3f} AUC-PR={auc_pr:.3f}")
for seuil in (0.3, 0.5, 0.7):
    pre, rap = pr(pred, "score", seuil)
    print(f">>   seuil {seuil} : précision={pct(pre)} rappel={pct(rap)}")
pre, rap = pr(pred, "alerte_regle")
print(f">> RÈGLES (toute alerte sur la transaction) : précision={pct(pre)} rappel={pct(rap)}")

print(">> RAPPEL PAR TYPE DE FRAUDE (transaction par transaction) : type | n | modèle (seuil 0.5) | règles")
for r in (pred.filter("label = 1").groupBy("fraude_injectee")
          .agg(F.count("*").alias("n"), F.avg((F.col("score") >= 0.5).cast("double")).alias("m"),
               F.avg("alerte_regle").alias("r")).collect()):
    print(f">>   {r['fraude_injectee']} | {r['n']} | {pct(r['m'])} | {pct(r['r'])}")

imp = model.stages[-1].featureImportances.toArray()
print(">> IMPORTANCE DES CARACTÉRISTIQUES : " +
      ", ".join(f"{f}={v:.2f}" for f, v in sorted(zip(feats, imp), key=lambda x: -x[1])))

model.write().overwrite().save("/data/models/rf_fraude")
pred.select("tx_id", "carte_id", "event_time", "score", "label").writeTo("lake.gold.scores_ml").createOrReplace()
print(">> Modèle sauvegardé (/data/models/rf_fraude) et scores écrits dans lake.gold.scores_ml")
