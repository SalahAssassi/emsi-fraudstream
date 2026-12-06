"""Couche BRONZE : copie brute et fidèle des topics Kafka dans Delta Lake.

Aucune transformation métier : le message est gardé tel quel (colonne `value`),
enrichi des métadonnées techniques qui permettent l'audit et le rejeu :
kafka_topic, kafka_partition, kafka_offset, kafka_timestamp, ingested_at, source.

Tables :
  bronze/transactions  <- topic transactions
  bronze/cdc           <- topics cdc.public.clients et cdc.public.cartes (Debezium)
  bronze/merchants     <- topic ref.merchants

Usage (dans le conteneur spark) :
  spark-submit src/fraudspark/bronze.py --trigger once        # rattrapage puis arrêt
  spark-submit src/fraudspark/bronze.py --trigger continuous  # temps réel
"""
import argparse

from pyspark.sql import functions as F

from fraudspark.common import KAFKA_BOOTSTRAP, checkpoint, path, spark_session, trigger_kwargs

SOURCES = {
    # table bronze : (option d'abonnement Kafka, valeur, libellé de la source)
    "transactions": ("subscribe", "transactions", "generateur"),
    "cdc": ("subscribePattern", r"cdc\.public\..*", "debezium"),
    "merchants": ("subscribe", "ref.merchants", "referentiel"),
}


def start_bronze_query(spark, table, trigger, starting_offsets="earliest", max_offsets=200_000):
    sub_opt, sub_val, source = SOURCES[table]
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
           .option(sub_opt, sub_val)
           .option("startingOffsets", starting_offsets)     # earliest = tout le journal
           .option("maxOffsetsPerTrigger", max_offsets)     # micro-batchs de taille bornée
           .option("failOnDataLoss", "false")
           .load())
    bronze = raw.select(
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),        # JSON brut, non parsé
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("ingested_at"),
        F.lit(source).alias("source"),
    ).withColumn("ingest_date", F.to_date("ingested_at"))
    return (bronze.writeStream.format("delta")
            .queryName(f"bronze_{table}")
            .outputMode("append")
            .option("checkpointLocation", checkpoint(f"bronze_{table}"))
            .partitionBy("ingest_date")
            .trigger(**trigger_kwargs(trigger))
            .start(path("bronze", table)))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--trigger", choices=["once", "continuous"], default="once")
    ap.add_argument("--tables", default="transactions,cdc,merchants")
    args = ap.parse_args()
    spark = spark_session("fraudstream-bronze")
    queries = [start_bronze_query(spark, t, args.trigger) for t in args.tables.split(",")]
    for q in queries:
        q.awaitTermination()
    for t in args.tables.split(","):
        n = spark.read.format("delta").load(path("bronze", t)).count()
        print(f"[bronze] {t:<13} {n:>10,} lignes  ({path('bronze', t)})")


if __name__ == "__main__":
    main()
