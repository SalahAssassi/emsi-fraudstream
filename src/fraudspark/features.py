"""Features ML par carte, SANS FUITE D'INFORMATION -> gold/features_transactions.

Règle anti-fuite : la feature d'une transaction n'utilise QUE des transactions de la même
carte strictement antérieures ou simultanées (fenêtres « vers le passé »), jamais le futur
ni le label. La même fonction `compute_features` sert à l'entraînement ET au scoring
temps réel (score.py) : pas d'écart entre ce que le modèle a appris et ce qu'il voit.

Usage : spark-submit src/fraudspark/features.py
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

FEATURE_COLS_NUM = ["amt", "log_amt", "ratio_moyenne_carte", "nb_tx_1h", "nb_tx_24h",
                    "montant_24h", "secondes_depuis_prec", "distance_km", "heure",
                    "jour_semaine", "est_nuit", "log_city_pop"]
FEATURE_COLS_CAT = ["category", "age_band", "gender"]
LABEL = "is_fraud"


def haversine_km(lat1, lon1, lat2, lon2):
    """Distance à vol d'oiseau entre le client et le commerçant (rayon terrestre 6 371 km)."""
    dlat, dlon = F.radians(lat2 - lat1), F.radians(lon2 - lon1)
    a = (F.sin(dlat / 2) ** 2
         + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.sin(dlon / 2) ** 2)
    return F.lit(2 * 6371.0) * F.asin(F.sqrt(a))


def compute_features(tx, prior=None):
    """tx : transactions Silver (au moins card_hash, trans_ts, amt, category, age_band, gender,
    city_pop, client_lat/long, merch_lat/long). Renvoie tx + colonnes de features.

    prior (optionnel, scoring temps réel) : résumé par carte des transactions PLUS ANCIENNES
    que `tx` (colonnes card_hash, prior_sum, prior_cnt, prior_last_ts). Il évite de relire tout
    l'historique à chaque micro-batch. Sans `prior` (entraînement), le résumé vaut 0 et la
    formule est exactement la même : moyenne passée = (somme passée) / (nombre passé)."""
    if prior is None:
        tx = (tx.withColumn("prior_sum", F.lit(0.0)).withColumn("prior_cnt", F.lit(0))
                .withColumn("prior_last_ts", F.lit(None).cast("long")))
    else:
        tx = (tx.join(prior, "card_hash", "left")
                .fillna({"prior_sum": 0.0, "prior_cnt": 0}))
    t = F.col("trans_ts").cast("long")                                    # secondes
    carte = Window.partitionBy("card_hash").orderBy(t)
    passe_strict = carte.rowsBetween(Window.unboundedPreceding, -1)      # transactions AVANT
    h1 = carte.rangeBetween(-3600, 0)                                    # dernière heure
    h24 = carte.rangeBetween(-86400, 0)                                  # dernières 24 h
    somme_passee = F.col("prior_sum") + F.coalesce(F.sum("amt").over(passe_strict), F.lit(0.0))
    nb_passe = F.col("prior_cnt") + F.count("amt").over(passe_strict)
    moy_passee = F.try_divide(somme_passee, nb_passe)       # NULL si aucun passé (pas d'erreur ANSI)
    precedente = F.coalesce(F.lag(t).over(carte), F.col("prior_last_ts"))
    return (tx
        .withColumn("log_amt", F.log1p("amt"))
        # ratio au panier moyen PASSÉ de la carte (1 pour la 1re transaction : pas d'historique)
        .withColumn("ratio_moyenne_carte", F.coalesce(F.try_divide(F.col("amt"), moy_passee), F.lit(1.0)))
        .withColumn("nb_tx_1h", F.count("*").over(h1))
        .withColumn("nb_tx_24h", F.count("*").over(h24))
        .withColumn("montant_24h", F.sum("amt").over(h24))
        # secondes depuis la transaction précédente (valeur haute = « pas de précédente »)
        .withColumn("secondes_depuis_prec",
                    F.coalesce((t - precedente).cast("double"), F.lit(1e7)))
        .drop("prior_sum", "prior_cnt", "prior_last_ts")
        .withColumn("distance_km", haversine_km(F.col("client_lat"), F.col("client_long"),
                                                F.col("merch_lat"), F.col("merch_long")))
        .withColumn("heure", F.hour("trans_ts"))
        .withColumn("jour_semaine", F.dayofweek("trans_ts"))
        .withColumn("est_nuit", ((F.col("heure") >= 22) | (F.col("heure") < 6)).cast("int"))
        .withColumn("log_city_pop", F.log1p("city_pop")))


if __name__ == "__main__":
    from fraudspark.common import path, spark_session
    spark = spark_session("fraudstream-features")
    tx = spark.read.format("delta").load(path("silver", "transactions"))
    feats = compute_features(tx).select(
        "trans_num", "trans_ts", "card_hash", "cc_masked", "merchant_id", "source_file",
        *FEATURE_COLS_NUM, *FEATURE_COLS_CAT, LABEL)
    (feats.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
          .save(path("gold", "features_transactions")))
    out = spark.read.format("delta").load(path("gold", "features_transactions"))
    print(f"[features] gold.features_transactions : {out.count():,} lignes")
    out.groupBy("source_file").count().orderBy("source_file").show()
    out.groupBy(LABEL).agg(*[F.round(F.avg(c), 2).alias(c) for c in
                             ["amt", "ratio_moyenne_carte", "nb_tx_24h", "secondes_depuis_prec",
                              "distance_km", "est_nuit"]]).show()
    out.select("trans_ts", "cc_masked", "amt", "ratio_moyenne_carte", "nb_tx_1h", "nb_tx_24h",
               "montant_24h", "secondes_depuis_prec", "distance_km", "est_nuit", LABEL) \
       .orderBy("cc_masked", "trans_ts").show(5, truncate=False)
