"""Vérifications de Bronze et Silver (sortie = preuve). Lecture seule."""
from pyspark.sql import functions as F

from fraudspark.common import path, spark_session

spark = spark_session("fraudstream-inspect-silver")
rd = lambda layer, t: spark.read.format("delta").load(path(layer, t))


def title(t):
    print(f"\n===== {t} =====")


title("1. Volumes Bronze / Silver")
for layer, t in [("bronze", "transactions"), ("bronze", "cdc"), ("bronze", "merchants"),
                 ("silver", "transactions"), ("silver", "transactions_rejected"),
                 ("silver", "quality_results"), ("silver", "cartes"), ("silver", "clients"),
                 ("silver", "merchants")]:
    print(f"  {layer}.{t:<24} {rd(layer, t).count():>10,}")

title("2. Bronze : répartition par topic / source (métadonnées Kafka)")
rd("bronze", "cdc").groupBy("kafka_topic", "source").count().orderBy("kafka_topic").show(truncate=False)
rd("bronze", "transactions").agg(F.min("kafka_offset"), F.max("kafka_offset"),
                                 F.countDistinct("kafka_partition").alias("partitions")).show()

title("3. Silver transactions : unicité de trans_num (déduplication)")
tx = rd("silver", "transactions")
n, nd = tx.count(), tx.select("trans_num").distinct().count()
print(f"  lignes = {n:,} ; trans_num distincts = {nd:,} ; doublons = {n - nd}")
bronze_tx = rd("bronze", "transactions")
nb = bronze_tx.count()
nb_distinct = bronze_tx.select(F.get_json_object("value", "$.trans_num").alias("t")).distinct().count()
print(f"  Bronze : {nb:,} messages, {nb_distinct:,} trans_num distincts (null compté 1 fois)")

title("4. Silver transactions : répartition par source_file")
tx.groupBy("source_file").agg(F.count("*").alias("n"), F.sum("is_fraud").alias("fraudes")) \
  .orderBy("source_file").show()

title("5. Pseudonymisation : schéma Silver (aucune colonne first/last/street/dob/cc_num/job)")
print("  colonnes :", ", ".join(tx.columns))
interdites = {"first", "last", "street", "dob", "cc_num", "job", "zip", "lat", "long"}
print("  colonnes PII présentes :", sorted(interdites & set(tx.columns)) or "aucune")
tx.select("trans_num", "trans_ts", "card_hash", "cc_masked", "category", "amt", "age_band",
          "zip3", "client_lat", "client_long", "is_fraud").show(3, truncate=False)

title("6. Quarantaine : nombre de lignes par motif de rejet")
rej = rd("silver", "transactions_rejected")
rej.select(F.explode("rejection_reasons").alias("motif")).groupBy("motif").count() \
   .orderBy("motif").show(truncate=False)
rej.select("trans_num", "amt", "category", "cc_masked", "rejection_reasons", "kafka_offset") \
   .show(5, truncate=False)

title("7. Great Expectations : expectations en échec (par batch)")
q = rd("silver", "quality_results")
q.groupBy("batch_id").agg(F.count("*").alias("expectations"),
                          F.sum(F.when(F.col("success"), 0).otherwise(1)).alias("echecs"),
                          F.max("element_count").alias("lignes")).orderBy("batch_id").show()
q.filter("NOT success").select("batch_id", "expectation", "column", "unexpected_count",
                               "unexpected_percent").orderBy("batch_id", "column").show(40, truncate=False)

title("8. Référentiels issus du CDC")
rd("silver", "cartes").groupBy("statut").count().show()
rd("silver", "cartes").filter("card_id = 270").select("card_id", "cc_masked", "plafond", "statut",
                                                      "cdc_op", "updated_at").show(truncate=False)
rd("silver", "clients").select("client_id", "gender", "city", "state", "zip3", "client_lat",
                               "age_band", "cdc_op").show(3, truncate=False)
rd("silver", "merchants").show(3, truncate=False)
