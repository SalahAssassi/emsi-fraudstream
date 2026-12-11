"""Test d'absence d'écart entraînement / temps réel (training-serving skew).

Pour un échantillon de transactions (les plus récentes de quelques cartes), on calcule les
features de deux façons :
  A. comme à l'entraînement : compute_features(historique COMPLET)
  B. comme le scoring temps réel : compute_features(historique des dernières 24 h, prior=résumé du passé)
puis on compare colonne par colonne. Attendu : 0 différence.
"""
from pyspark.sql import functions as F

from fraudspark.common import path, spark_session
from fraudspark.features import FEATURE_COLS_NUM, compute_features

spark = spark_session("fraudstream-verify-features")
hist = spark.read.format("delta").load(path("silver", "transactions"))

# échantillon : les 300 transactions synthétiques les plus récentes (= ce que voit le flux)
batch = hist.filter("source_file = 'synthetic'").orderBy(F.desc("trans_ts")).limit(300)
cards = batch.select("card_hash").distinct()
batch_ids = batch.select("trans_num")
cutoff_s = int(batch.agg(F.min("trans_ts")).first()[0].timestamp()) - 86400

h = hist.join(cards, "card_hash")
a = compute_features(h).join(batch_ids, "trans_num")                       # méthode entraînement
prior = (h.filter(F.col("trans_ts").cast("long") < cutoff_s).groupBy("card_hash")
          .agg(F.sum("amt").alias("prior_sum"), F.count("amt").alias("prior_cnt"),
               F.max(F.col("trans_ts").cast("long")).alias("prior_last_ts")))
b = compute_features(h.filter(F.col("trans_ts").cast("long") >= cutoff_s), prior) \
      .join(batch_ids, "trans_num")                                        # méthode temps réel

cmp = a.select("trans_num", *[F.col(c).alias("a_" + c) for c in FEATURE_COLS_NUM]) \
       .join(b.select("trans_num", *[F.col(c).alias("b_" + c) for c in FEATURE_COLS_NUM]), "trans_num")
print(f"transactions comparées : {cmp.count()} (cartes : {cards.count()})")
diffs = cmp.agg(*[F.sum((F.abs(F.col("a_" + c) - F.col("b_" + c)) > 1e-6).cast("int")).alias(c)
                  for c in FEATURE_COLS_NUM]).first().asDict()
for c, v in diffs.items():
    print(f"  {c:<22} différences : {v}")
print("RÉSULTAT :", "IDENTIQUES" if sum(diffs.values()) == 0 else "ÉCART DÉTECTÉ")
