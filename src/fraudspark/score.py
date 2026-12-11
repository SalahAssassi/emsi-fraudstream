"""Scoring : modèle MLflow « production » + règles CDC -> gold/fraud_alerts + topic fraud.alerts.

Une alerte est levée si au moins un motif est vrai :
  - score_ml           : probabilité de fraude >= seuil du modèle (choisi en validation)
  - carte_bloquee      : la carte est bloquée dans le référentiel (état venu du CDC Debezium)
  - depassement_plafond: montant > plafond de la carte (idem)

Modes :
  batch  : score une source déjà featurisée (ex. --source fraudTest) depuis gold/features_transactions
  stream : lit silver/transactions en continu ; pour chaque micro-batch, calcule les features avec
           la MÊME fonction qu'à l'entraînement (historique récent + résumé du passé ancien)

Usage : spark-submit src/fraudspark/score.py --mode batch --source fraudTest
        spark-submit src/fraudspark/score.py --mode stream [--trigger once|continuous]
"""
import argparse
import os
import time

import mlflow
import mlflow.spark
from mlflow.tracking import MlflowClient
from delta.tables import DeltaTable
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from fraudspark.common import (KAFKA_BOOTSTRAP, checkpoint, path, spark_session, table_exists,
                               trigger_kwargs, write_metric)
from fraudspark.features import compute_features
from fraudspark.train import MODEL_NAME


def load_production_model():
    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
    mv = MlflowClient().get_model_version_by_alias(MODEL_NAME, "production")
    model = mlflow.spark.load_model(f"models:/{MODEL_NAME}@production")
    return model, float(mv.tags.get("seuil", 0.5)), mv.version, mv.tags.get("modele", "?")


def build_alerts(spark, feats, model, seuil, version, mode):
    cartes = spark.read.format("delta").load(path("silver", "cartes")) \
                  .select("card_hash", "statut", "plafond")
    scored = (model.transform(feats)
              .withColumn("score", F.round(vector_to_array("probability")[1], 4))
              .join(cartes, "card_hash", "left"))
    motifs = F.filter(F.array(
        F.when(F.col("score") >= seuil, F.lit("score_ml")),
        F.when(F.col("statut") == "bloquee", F.lit("carte_bloquee")),
        F.when(F.col("amt") > F.col("plafond"), F.lit("depassement_plafond"))), lambda m: m.isNotNull())
    return (scored.withColumn("motifs", motifs).filter(F.size("motifs") > 0)
            .select("trans_num", "trans_ts", "card_hash", "cc_masked", "merchant_id", "category",
                    "amt", "score", F.lit(seuil).alias("seuil"), "motifs",
                    F.col("statut").alias("statut_carte"), "plafond",
                    F.col("is_fraud").alias("label_connu"), "source_file",
                    F.lit(str(version)).alias("version_modele"), F.lit(mode).alias("mode"),
                    F.current_timestamp().alias("alerte_creee_le")))


def publish(spark, alerts, batch_tag):
    """Écrit les alertes (MERGE sur trans_num : pas de double alerte) puis les envoie dans Kafka."""
    alerts = alerts.persist()
    target = path("gold", "fraud_alerts")
    if not table_exists(spark, target):
        alerts.write.format("delta").save(target)
        new = alerts
    else:
        known = spark.read.format("delta").load(target).select("trans_num")
        # matérialisé AVANT le MERGE : évalué après, l'anti-jointure relirait la table déjà
        # enrichie et ne trouverait aucune nouvelle alerte (rien ne partirait dans Kafka)
        new = alerts.join(known, "trans_num", "left_anti").localCheckpoint(eager=True)
        (DeltaTable.forPath(spark, target).alias("t").merge(new.alias("s"), "t.trans_num = s.trans_num")
            .whenNotMatchedInsertAll().execute())
    n = new.count()
    if n:
        (new.select(F.col("card_hash").alias("key"), F.to_json(F.struct(
                "trans_num", F.col("trans_ts").cast("string").alias("trans_ts"), "cc_masked",
                "category", "amt", "score", "seuil", "motifs", "statut_carte", "version_modele",
                F.col("alerte_creee_le").cast("string").alias("alerte_creee_le"))).alias("value"))
            .write.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("topic", "fraud.alerts").save())
    print(f"[score] {batch_tag}: {n} nouvelle(s) alerte(s) publiée(s) dans gold.fraud_alerts et fraud.alerts",
          flush=True)
    alerts.unpersist()
    return n


def stream_handler(spark, model, seuil, version):
    hist = spark.read.format("delta").load(path("silver", "transactions"))

    def handle(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        t0 = time.time()
        batch = batch_df.select("trans_num").distinct()
        cards = batch_df.select("card_hash").distinct()
        cutoff = batch_df.agg(F.min("trans_ts")).first()[0]
        cutoff_s = int(cutoff.timestamp()) - 86400              # 24 h avant la plus ancienne
        h = hist.join(F.broadcast(cards), "card_hash")
        # passé ancien (> 24 h) résumé par carte ; passé récent (<= 24 h) gardé ligne à ligne
        prior = (h.filter(F.col("trans_ts").cast("long") < cutoff_s).groupBy("card_hash")
                  .agg(F.sum("amt").alias("prior_sum"), F.count("amt").alias("prior_cnt"),
                       F.max(F.col("trans_ts").cast("long")).alias("prior_last_ts")))
        recent = h.filter(F.col("trans_ts").cast("long") >= cutoff_s)
        feats = compute_features(recent, prior).join(F.broadcast(batch), "trans_num")
        n_tx = batch_df.count()
        n = publish(spark, build_alerts(spark, feats, model, seuil, version, "stream"),
                    f"micro-batch {batch_id} ({n_tx} tx)")
        lat = batch_df.agg(F.avg(F.unix_timestamp(F.current_timestamp())
                                 - F.unix_timestamp("kafka_timestamp"))).first()[0]
        write_metric("score", batch_id, {"transactions": n_tx, "alertes": n,
                                         "duree_s": time.time() - t0, "latence_moy_s": lat})
        print(f"[score] micro-batch {batch_id} traité en {time.time() - t0:.1f} s", flush=True)
    return handle


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["batch", "stream"], default="batch")
    ap.add_argument("--source", default="fraudTest", help="mode batch : valeur de source_file")
    ap.add_argument("--trigger", choices=["once", "continuous"], default="continuous")
    ap.add_argument("--starting-version", default=None,
                    help="mode stream : version Delta de silver.transactions à partir de laquelle lire")
    args = ap.parse_args()
    spark = spark_session("fraudstream-score")
    model, seuil, version, kind = load_production_model()
    print(f"[score] modèle {MODEL_NAME} v{version} ({kind}), seuil {seuil}", flush=True)

    if args.mode == "batch":
        feats = (spark.read.format("delta").load(path("gold", "features_transactions"))
                 .filter(F.col("source_file") == args.source))
        publish(spark, build_alerts(spark, feats, model, seuil, version, "batch"), f"batch {args.source}")
    else:
        reader = spark.readStream.format("delta").option("skipChangeCommits", "true")  # effacement RGPD (D42)
        if args.starting_version:
            reader = reader.option("startingVersion", args.starting_version)
        q = (reader.load(path("silver", "transactions")).writeStream.queryName("score_stream")
             .foreachBatch(stream_handler(spark, model, seuil, version))
             .option("checkpointLocation", checkpoint("score_stream"))
             .trigger(**trigger_kwargs(args.trigger, "30 seconds")).start())
        q.awaitTermination()

    a = spark.read.format("delta").load(path("gold", "fraud_alerts"))
    print(f"[score] gold.fraud_alerts : {a.count():,} alertes au total")
    a.select(F.explode("motifs").alias("motif")).groupBy("motif").count().show()
    a.groupBy("mode", "label_connu").count().orderBy("mode", "label_connu").show()


if __name__ == "__main__":
    main()
