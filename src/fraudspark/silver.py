"""Couche SILVER : données nettoyées, typées, dédupliquées, PSEUDONYMISÉES et validées.

silver/transactions          transactions valides (sans données personnelles directes)
silver/transactions_rejected quarantaine : lignes violant au moins une règle qualité
silver/quality_results       résultat Great Expectations de chaque micro-batch
silver/cartes, silver/clients état courant des référentiels (issus du CDC Debezium)
silver/merchants             référentiel commerçants (dernière version)

Usage : spark-submit src/fraudspark/silver.py --trigger once|continuous
"""
import argparse
import os

from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from fraudspark.common import checkpoint, path, spark_session, table_exists, trigger_kwargs, write_metric
from fraudspark.quality import GEValidator, add_rejection_reasons

SALT = os.getenv("PSEUDO_SALT", "fraudstream-dev-salt")

TX_FIELDS = ["row_idx", "trans_date_trans_time", "cc_num", "merchant", "category", "amt",
             "first", "last", "gender", "street", "city", "state", "zip", "lat", "long",
             "city_pop", "job", "dob", "trans_num", "unix_time", "merch_lat", "merch_long",
             "is_fraud", "source_file"]
TX_SCHEMA = T.StructType([T.StructField(c, T.StringType()) for c in TX_FIELDS])


# ─────────────────────────── pseudonymisation ───────────────────────────
def card_hash(col):
    """SHA-256 salé du numéro de carte : identifiant stable, non réversible sans le sel."""
    return F.sha2(F.concat(F.lit(SALT), col), 256)


def mask_pan(col):
    """PAN masqué 6+4 (norme PCI-DSS) : 6 premiers chiffres (BIN) + étoiles + 4 derniers."""
    stars = F.repeat(F.lit("*"), F.greatest(F.length(col) - 10, F.lit(0)))
    return F.concat(F.substring(col, 1, 6), stars, F.substring(col, -4, 4))


def age_band(age_col):
    return (F.when(age_col < 18, "<18").when(age_col <= 25, "18-25").when(age_col <= 35, "26-35")
             .when(age_col <= 45, "36-45").when(age_col <= 55, "46-55").when(age_col <= 65, "56-65")
             .when(age_col.isNotNull(), "66+"))


def merchant_id(col):
    """Même identifiant que publish_merchants.py : 'M' + 10 premiers hexa du SHA-1."""
    return F.concat(F.lit("M"), F.substring(F.sha1(col), 1, 10))


# ─────────────────────────── transactions ───────────────────────────
def parse_transactions(bronze):
    j = F.from_json("value", TX_SCHEMA)
    p = bronze.select(F.col("value"), j.alias("t"), "kafka_partition", "kafka_offset",
                      "kafka_timestamp").select("t.*", "value", "kafka_partition", "kafka_offset",
                                                "kafka_timestamp")
    return (p
        # typage avec try_cast / try_to_timestamp : en mode ANSI (défaut de Spark 4) un cast
        # impossible ferait échouer tout le job ; ici il donne NULL -> la ligne part en quarantaine
        .withColumn("trans_ts", F.try_to_timestamp("trans_date_trans_time", F.lit("yyyy-MM-dd HH:mm:ss")))
        .withColumn("amt", F.col("amt").try_cast("double"))
        .withColumn("lat", F.col("lat").try_cast("double"))
        .withColumn("long", F.col("long").try_cast("double"))
        .withColumn("merch_lat", F.col("merch_lat").try_cast("double"))
        .withColumn("merch_long", F.col("merch_long").try_cast("double"))
        .withColumn("city_pop", F.col("city_pop").try_cast("int"))
        .withColumn("is_fraud", F.col("is_fraud").try_cast("int"))
        .withColumn("dob", F.to_date(F.try_to_timestamp("dob", F.lit("yyyy-MM-dd"))))
        # row_idx (index du CSV) et unix_time (décalé de 7 ans) sont abandonnés
        .drop("row_idx", "unix_time")
        # clé de dédup : trans_num, ou position Kafka si trans_num absent (sinon toutes
        # les lignes sans trans_num seraient vues comme UN SEUL doublon)
        .withColumn("dedup_key", F.coalesce("trans_num", F.concat_ws(
            "-", F.lit("sans-id"), "kafka_partition", "kafka_offset"))))


def pseudonymize_transactions(df):
    age = F.floor(F.months_between("trans_ts", "dob") / 12).cast("int")
    return df.select(
        "trans_num", "trans_ts", F.to_date("trans_ts").alias("trans_date"),
        card_hash(F.col("cc_num")).alias("card_hash"),
        mask_pan(F.col("cc_num")).alias("cc_masked"),
        "merchant", merchant_id(F.col("merchant")).alias("merchant_id"), "category", "amt",
        "gender", "city", "state",
        F.substring("zip", 1, 3).alias("zip3"),                       # zip tronqué
        F.round("lat", 2).alias("client_lat"),                        # ~1 km de précision
        F.round("long", 2).alias("client_long"),
        "city_pop", age_band(age).alias("age_band"),                  # dob -> tranche d'âge
        "merch_lat", "merch_long", "is_fraud", "source_file",
        "kafka_partition", "kafka_offset", "kafka_timestamp",
        F.current_timestamp().alias("silver_processed_at"),
    )   # first, last, street, job, dob, cc_num en clair : supprimés


def merge_insert_only(spark, df, target, key):
    """MERGE idempotent : n'insère que les clés absentes (rejouer un batch ne duplique rien)."""
    if not table_exists(spark, target):
        df.write.format("delta").partitionBy("trans_date").save(target)
        return
    (DeltaTable.forPath(spark, target).alias("t")
        .merge(df.alias("s"), f"t.{key} = s.{key}")
        .whenNotMatchedInsertAll().execute())


def make_tx_batch_handler(spark):
    ge = GEValidator()

    def handle(batch_df, batch_id):
        df = add_rejection_reasons(batch_df).persist()
        if df.isEmpty():
            df.unpersist(); return
        # 1) Great Expectations sur le micro-batch entrant (rapport de qualité)
        ok, rows = ge.validate(df, batch_id)
        (spark.createDataFrame(rows).write.format("delta").mode("append")
             .option("txnAppId", "silver_quality").option("txnVersion", batch_id)  # idempotent
             .save(path("silver", "quality_results")))
        # 2) quarantaine : pas de données personnelles en clair, lien vers Bronze par l'offset
        rejected = df.filter(F.size("rejection_reasons") > 0)
        (rejected.select(
            "trans_num", "trans_date_trans_time", "category", "amt", "is_fraud", "gender",
            mask_pan(F.col("cc_num")).alias("cc_masked"), "rejection_reasons",
            "kafka_partition", "kafka_offset", "kafka_timestamp",
            F.lit(int(batch_id)).alias("batch_id"), F.current_timestamp().alias("rejected_at"))
         .write.format("delta").mode("append")
         .option("txnAppId", "silver_rejected").option("txnVersion", batch_id)
         .save(path("silver", "transactions_rejected")))
        # 3) lignes valides -> pseudonymisation -> MERGE sur trans_num
        valid = pseudonymize_transactions(df.filter(F.size("rejection_reasons") == 0))
        merge_insert_only(spark, valid.dropDuplicates(["trans_num"]),
                          path("silver", "transactions"), "trans_num")
        n_rej = rejected.count()
        stats = df.agg(F.count("*").alias("n"),
                       # latence de bout en bout : arrivée dans Kafka -> écriture Silver
                       F.avg(F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp("kafka_timestamp"))
                        .alias("lat_moy"),
                       F.max(F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp("kafka_timestamp"))
                        .alias("lat_max")).first()
        write_metric("silver", batch_id, {"lignes": stats["n"], "quarantaine": n_rej,
                                          "ge_succes": ok, "latence_moy_s": stats["lat_moy"],
                                          "latence_max_s": stats["lat_max"]})
        print(f"[silver] batch {batch_id}: {stats['n']:,} lignes, {n_rej:,} en quarantaine, "
              f"GE {'OK' if ok else 'ÉCHECS'}", flush=True)
        df.unpersist()
    return handle


def start_transactions(spark, trigger):
    bronze = (spark.readStream.format("delta")
              .option("maxFilesPerTrigger", 8)
              # effacement RGPD (DELETE dans Bronze) : commit ignoré au lieu d'arrêter le flux (D42)
              .option("skipChangeCommits", "true")
              .load(path("bronze", "transactions")))
    parsed = (parse_transactions(bronze)
              # Watermark de 10 min sur l'heure d'ARRIVÉE dans Kafka (voir DECISIONS) :
              # l'état de dédup est purgé après 10 min ; MERGE couvre les doublons plus tardifs.
              .withWatermark("kafka_timestamp", "10 minutes")
              .dropDuplicatesWithinWatermark(["dedup_key"]))
    return (parsed.writeStream.queryName("silver_transactions")
            .foreachBatch(make_tx_batch_handler(spark))
            .option("checkpointLocation", checkpoint("silver_transactions"))
            .trigger(**trigger_kwargs(trigger)).start())


# ─────────────────────────── référentiels (CDC) ───────────────────────────
CARTE_SCHEMA = T.StructType([
    T.StructField("card_id", T.IntegerType()), T.StructField("cc_num", T.StringType()),
    T.StructField("client_id", T.IntegerType()), T.StructField("plafond", T.StringType()),
    T.StructField("statut", T.StringType()), T.StructField("created_at", T.LongType()),
    T.StructField("updated_at", T.LongType())])
CLIENT_SCHEMA = T.StructType([
    T.StructField("client_id", T.IntegerType()), T.StructField("first_name", T.StringType()),
    T.StructField("last_name", T.StringType()), T.StructField("gender", T.StringType()),
    T.StructField("street", T.StringType()), T.StructField("city", T.StringType()),
    T.StructField("state", T.StringType()), T.StructField("zip", T.StringType()),
    T.StructField("lat", T.StringType()), T.StructField("long", T.StringType()),
    T.StructField("city_pop", T.IntegerType()), T.StructField("job", T.StringType()),
    T.StructField("dob", T.IntegerType()),                 # jours depuis 1970 (Debezium)
    T.StructField("created_at", T.LongType()), T.StructField("updated_at", T.LongType())])


def envelope(schema):
    return T.StructType([T.StructField("before", schema), T.StructField("after", schema),
                         T.StructField("op", T.StringType()), T.StructField("ts_ms", T.LongType())])


def latest_per_key(df, key):
    """Dernier événement par clé (même clé -> même partition -> l'offset donne l'ordre)."""
    w = Window.partitionBy(key).orderBy(F.col("kafka_offset").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def upsert_delete(spark, df, target, key):
    """Applique l'état final : op 'd' -> DELETE, sinon UPSERT (c, u, r)."""
    if not table_exists(spark, target):
        df.filter("cdc_op != 'd'").write.format("delta").save(target)
        return
    (DeltaTable.forPath(spark, target).alias("t")
        .merge(df.alias("s"), f"t.{key} = s.{key}")
        .whenMatchedDelete(condition="s.cdc_op = 'd'")
        .whenMatchedUpdateAll(condition="s.cdc_op != 'd'")
        .whenNotMatchedInsertAll(condition="s.cdc_op != 'd'")
        .execute())


def ms_to_ts(c):
    return F.timestamp_millis(F.col(c))


def handle_cdc(spark):
    def handle(batch_df, batch_id):
        events = batch_df.filter(F.col("value").isNotNull())       # ignore les tombstones
        # --- cartes ---
        c = (events.filter("kafka_topic = 'cdc.public.cartes'")
             .select(F.from_json("value", envelope(CARTE_SCHEMA)).alias("e"), "kafka_offset")
             .select(F.coalesce("e.after", "e.before").alias("r"), F.col("e.op").alias("cdc_op"),
                     ms_to_ts("e.ts_ms").alias("cdc_ts"), "kafka_offset")
             .select("r.card_id", card_hash(F.col("r.cc_num")).alias("card_hash"),
                     mask_pan(F.col("r.cc_num")).alias("cc_masked"),
                     "r.client_id", F.col("r.plafond").try_cast("decimal(10,2)").alias("plafond"),
                     "r.statut", ms_to_ts("r.created_at").alias("created_at"),
                     ms_to_ts("r.updated_at").alias("updated_at"), "cdc_op", "cdc_ts", "kafka_offset"))
        upsert_delete(spark, latest_per_key(c, "card_id").drop("kafka_offset"),
                      path("silver", "cartes"), "card_id")
        # --- clients (pseudonymisés : ni nom, ni rue, ni métier, ni date de naissance) ---
        k = (events.filter("kafka_topic = 'cdc.public.clients'")
             .select(F.from_json("value", envelope(CLIENT_SCHEMA)).alias("e"), "kafka_offset")
             .select(F.coalesce("e.after", "e.before").alias("r"), F.col("e.op").alias("cdc_op"),
                     ms_to_ts("e.ts_ms").alias("cdc_ts"), "kafka_offset"))
        dob = F.date_add(F.lit("1970-01-01").cast("date"), F.col("r.dob"))
        k = k.select("r.client_id", "r.gender", "r.city", "r.state",
                     F.substring("r.zip", 1, 3).alias("zip3"),
                     F.round(F.col("r.lat").try_cast("double"), 2).alias("client_lat"),
                     F.round(F.col("r.long").try_cast("double"), 2).alias("client_long"),
                     "r.city_pop",
                     age_band(F.floor(F.months_between(F.current_date(), dob) / 12)).alias("age_band"),
                     ms_to_ts("r.updated_at").alias("updated_at"), "cdc_op", "cdc_ts", "kafka_offset")
        upsert_delete(spark, latest_per_key(k, "client_id").drop("kafka_offset"),
                      path("silver", "clients"), "client_id")
        print(f"[silver] cdc batch {batch_id} appliqué", flush=True)
    return handle


def handle_merchants(spark):
    schema = T.StructType([T.StructField(c, T.StringType()) for c in
                           ["merchant_id", "merchant", "merchant_name", "category", "updated_at"]])

    def handle(batch_df, batch_id):
        m = (batch_df.filter(F.col("value").isNotNull())
             .select(F.from_json("value", schema).alias("m"), "kafka_offset").select("m.*", "kafka_offset"))
        m = latest_per_key(m, "merchant").drop("kafka_offset").withColumn("cdc_op", F.lit("u"))
        upsert_delete(spark, m, path("silver", "merchants"), "merchant")
        print(f"[silver] merchants batch {batch_id} appliqué", flush=True)
    return handle


def start_foreach(spark, bronze_table, name, handler, trigger):
    return (spark.readStream.format("delta").option("skipChangeCommits", "true")   # D42
            .load(path("bronze", bronze_table))
            .writeStream.queryName(name).foreachBatch(handler)
            .option("checkpointLocation", checkpoint(name))
            .trigger(**trigger_kwargs(trigger)).start())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--trigger", choices=["once", "continuous"], default="once")
    ap.add_argument("--tables", default="merchants,cdc,transactions")
    args = ap.parse_args()
    spark = spark_session("fraudstream-silver")
    tables = args.tables.split(",")
    qs = []
    if "merchants" in tables:
        qs.append(start_foreach(spark, "merchants", "silver_merchants", handle_merchants(spark), args.trigger))
    if "cdc" in tables:
        qs.append(start_foreach(spark, "cdc", "silver_cdc", handle_cdc(spark), args.trigger))
    if "transactions" in tables:
        qs.append(start_transactions(spark, args.trigger))
    for q in qs:
        q.awaitTermination()
    for t in ["transactions", "transactions_rejected", "quality_results", "cartes", "clients", "merchants"]:
        p = path("silver", t)
        if table_exists(spark, p):
            print(f"[silver] {t:<22} {spark.read.format('delta').load(p).count():>10,} lignes")


if __name__ == "__main__":
    main()
