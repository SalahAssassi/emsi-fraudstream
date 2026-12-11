"""Outils du rejeu Kappa (DAG replay_kappa).

  reset   : supprime les tables et checkpoints de la version cible (ex. _v2) -> nouveau checkpoint,
            donc Spark relira Kafka depuis `earliest`
  compare : compare les tables v1 (sans suffixe) et v2 (suffixe) : volumes, fraudes, montants

Usage :
  FS_TABLE_SUFFIX=_v2 spark-submit src/fraudspark/kappa_replay.py reset
  spark-submit src/fraudspark/kappa_replay.py compare --suffix _v2
"""
import argparse
import os

from pyspark.sql import functions as F

from fraudspark.common import LAKE, spark_session

TABLES = [("bronze", "transactions"), ("bronze", "cdc"), ("bronze", "merchants"),
          ("silver", "transactions"), ("silver", "transactions_rejected"), ("silver", "cartes"),
          ("silver", "clients"), ("silver", "merchants"), ("silver", "quality_results"),
          ("gold", "fact_transactions"), ("gold", "cube_fraude"), ("gold", "kpi_daily")]


def fs_for(spark, p):
    jvm = spark.sparkContext._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(p)
    return hpath.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()), hpath


def reset(spark, suffix):
    if not suffix:
        raise SystemExit("Refus : reset sans suffixe effacerait la version 1 (production).")
    for p in [f"{LAKE}/{layer}/{t}{suffix}" for layer in ("bronze", "silver", "gold")
              for t in ("transactions", "cdc", "merchants", "transactions_rejected", "quality_results",
                        "cartes", "clients", "fact_transactions", "dim_date", "dim_time", "dim_card",
                        "dim_client", "dim_merchant", "cube_fraude", "kpi_daily", "agg_categorie",
                        "agg_etat", "agg_heatmap")] + \
             [f"{LAKE}/checkpoints/{c}{suffix}" for c in
              ("bronze_transactions", "bronze_cdc", "bronze_merchants", "silver_transactions",
               "silver_cdc", "silver_merchants")]:
        fs, hp = fs_for(spark, p)
        if fs.exists(hp):
            fs.delete(hp, True)
            print(f"[kappa] supprimé : {p}")
    print(f"[kappa] version {suffix} remise à zéro : le prochain Bronze relira Kafka depuis earliest")


def exists(spark, p):
    fs, hp = fs_for(spark, p)
    return fs.exists(hp)


def compare(spark, suffix):
    print(f"\n{'table':<34}{'v1':>14}{suffix:>14}{'écart':>10}")
    for layer, t in TABLES:
        p1, p2 = f"{LAKE}/{layer}/{t}", f"{LAKE}/{layer}/{t}{suffix}"
        n1 = spark.read.format("delta").load(p1).count() if exists(spark, p1) else None
        n2 = spark.read.format("delta").load(p2).count() if exists(spark, p2) else None
        ecart = (n2 - n1) if n1 is not None and n2 is not None else ""
        print(f"{layer + '.' + t:<34}{str(n1):>14}{str(n2):>14}{str(ecart):>10}")
    for v, s in (("v1", ""), (suffix, suffix)):
        f = spark.read.format("delta").load(f"{LAKE}/gold/fact_transactions{s}")
        r = f.agg(F.count("*").alias("n"), F.sum("est_fraude").alias("fraudes"),
                  F.round(F.sum("montant"), 2).alias("montant")).first()
        print(f"[kappa] gold.fact_transactions {v:<4}: {r['n']:,} transactions, {r['fraudes']:,} fraudes, "
              f"montant total {r['montant']:,}")
    r1 = spark.read.format("delta").load(f"{LAKE}/silver/transactions_rejected")
    r2 = spark.read.format("delta").load(f"{LAKE}/silver/transactions_rejected{suffix}")
    for v, r in (("v1", r1), (suffix, r2)):
        print(f"[kappa] motifs de quarantaine {v} :")
        r.select(F.explode("rejection_reasons").alias("motif")).groupBy("motif").count() \
         .orderBy(F.desc("count")).show(truncate=False)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("action", choices=["reset", "compare"])
    ap.add_argument("--suffix", default=os.getenv("FS_TABLE_SUFFIX", "_v2"))
    a = ap.parse_args()
    spark = spark_session(f"fraudstream-kappa-{a.action}")
    reset(spark, a.suffix) if a.action == "reset" else compare(spark, a.suffix)
