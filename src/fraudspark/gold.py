"""Couche GOLD : modèle en étoile + agrégats métier, calculés en Spark SQL depuis Silver.

Étoile :  fact_transactions  +  dim_date, dim_time, dim_card, dim_client, dim_merchant
Agrégats : cube_fraude (GROUP BY CUBE), kpi_daily, agg_categorie, agg_etat, agg_heatmap

Gold est entièrement recalculable depuis Silver (principe Kappa : rien n'est saisi à la main),
donc chaque exécution réécrit les tables (overwrite), de façon atomique grâce à Delta.

Usage : spark-submit src/fraudspark/gold.py
"""
from fraudspark.common import path, spark_session, table_exists

spark = spark_session("fraudstream-gold")


def view(layer, table, name=None):
    spark.read.format("delta").load(path(layer, table)).createOrReplaceTempView(name or table)


def save(sql, table, show=0):
    df = spark.sql(sql)
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .save(path("gold", table)))
    n = spark.read.format("delta").load(path("gold", table)).count()
    print(f"[gold] {table:<18} {n:>10,} lignes")
    if show:
        spark.read.format("delta").load(path("gold", table)).show(show, truncate=False)


view("silver", "transactions", "s_tx")
view("silver", "cartes", "s_cartes")
view("silver", "clients", "s_clients")
view("silver", "merchants", "s_merchants")

# ───────────────────────────── dimensions ─────────────────────────────
save("""
SELECT DISTINCT
  CAST(date_format(trans_date, 'yyyyMMdd') AS INT) AS date_key,
  trans_date                                       AS date,
  year(trans_date)                                 AS annee,
  quarter(trans_date)                              AS trimestre,
  month(trans_date)                                AS mois,
  date_format(trans_date, 'MMMM')                  AS nom_mois,
  dayofmonth(trans_date)                           AS jour,
  dayofweek(trans_date)                            AS jour_semaine,      -- 1 = dimanche
  date_format(trans_date, 'EEEE')                  AS nom_jour,
  dayofweek(trans_date) IN (1, 7)                  AS week_end
FROM s_tx""", "dim_date")

save("""
SELECT h AS heure,
       CASE WHEN h < 6 THEN 'nuit' WHEN h < 12 THEN 'matin'
            WHEN h < 18 THEN 'apres-midi' WHEN h < 22 THEN 'soir' ELSE 'nuit' END AS periode,
       (h >= 22 OR h < 6) AS est_nuit
FROM (SELECT explode(sequence(0, 23)) AS h)""", "dim_time")

save("""
SELECT card_hash, cc_masked, client_id, plafond, statut, updated_at AS statut_maj_le
FROM s_cartes""", "dim_card")

save("""
SELECT client_id, gender AS genre, age_band AS tranche_age, city AS ville, state AS etat,
       zip3, city_pop AS population_ville, client_lat, client_long
FROM s_clients""", "dim_client")

save("""
SELECT merchant_id, merchant_name AS nom_commercant, category AS categorie_principale
FROM s_merchants""", "dim_merchant")

# ───────────────────────────── fait ─────────────────────────────
# Grain : une ligne = une transaction. Clés vers les 5 dimensions + mesures (montant, fraude).
save("""
SELECT t.trans_num,
       CAST(date_format(t.trans_date, 'yyyyMMdd') AS INT) AS date_key,
       hour(t.trans_ts)                                   AS heure,
       t.card_hash, c.client_id, t.merchant_id,
       t.category                                         AS categorie,
       t.amt                                              AS montant,
       t.is_fraud                                         AS est_fraude,
       t.trans_ts, t.source_file
FROM s_tx t LEFT JOIN s_cartes c ON t.card_hash = c.card_hash""", "fact_transactions")

for t in ["fact_transactions", "dim_date", "dim_time", "dim_card", "dim_client", "dim_merchant"]:
    view("gold", t)

# ───────────────────────────── cube OLAP ─────────────────────────────
# GROUP BY CUBE(a, b, c) calcule les 2^3 = 8 combinaisons de regroupement en une seule requête :
# (cat, âge, période), (cat, âge), (cat, période), (âge, période), (cat), (âge), (période), ().
# GROUPING_ID indique quelles colonnes ont été « agrégées » (valeur NULL = « tous »).
save("""
SELECT f.categorie, cl.tranche_age, ti.periode,
       GROUPING_ID(f.categorie, cl.tranche_age, ti.periode) AS niveau_agregation,
       COUNT(*)                         AS nb_transactions,
       SUM(f.est_fraude)                AS nb_fraudes,
       ROUND(100 * AVG(f.est_fraude), 3) AS taux_fraude_pct,
       ROUND(SUM(f.montant), 2)         AS montant_total,
       ROUND(SUM(f.montant * f.est_fraude), 2) AS montant_fraude
FROM fact_transactions f
JOIN dim_client cl ON f.client_id = cl.client_id
JOIN dim_time  ti ON f.heure = ti.heure
GROUP BY CUBE(f.categorie, cl.tranche_age, ti.periode)""", "cube_fraude")

# ───────────────────────────── KPI et agrégats pour les tableaux de bord ─────────────────────────────
alerts_join, alerts_col = "", "0"
if table_exists(spark, path("gold", "fraud_alerts")):
    view("gold", "fraud_alerts")
    alerts_join = """LEFT JOIN (SELECT CAST(date_format(trans_ts, 'yyyyMMdd') AS INT) AS date_key,
                                COUNT(*) AS n FROM fraud_alerts GROUP BY 1) a ON a.date_key = f.date_key"""
    alerts_col = "COALESCE(MAX(a.n), 0)"
save(f"""
SELECT d.date, f.date_key,
       COUNT(*)                                  AS nb_transactions,
       SUM(f.est_fraude)                         AS nb_fraudes,
       ROUND(100 * AVG(f.est_fraude), 3)         AS taux_fraude_pct,
       ROUND(SUM(f.montant), 2)                  AS montant_total,
       ROUND(SUM(f.montant * f.est_fraude), 2)   AS montant_fraude,
       ROUND(AVG(f.montant), 2)                  AS panier_moyen,
       COUNT(DISTINCT f.card_hash)               AS nb_cartes_actives,
       {alerts_col}                              AS nb_alertes
FROM fact_transactions f JOIN dim_date d ON f.date_key = d.date_key
{alerts_join}
GROUP BY d.date, f.date_key""", "kpi_daily")

save("""
SELECT categorie, COUNT(*) AS nb_transactions, SUM(est_fraude) AS nb_fraudes,
       ROUND(100 * AVG(est_fraude), 3) AS taux_fraude_pct,
       ROUND(SUM(montant * est_fraude), 2) AS montant_fraude
FROM fact_transactions GROUP BY categorie""", "agg_categorie")

save("""
SELECT cl.etat, COUNT(*) AS nb_transactions, SUM(f.est_fraude) AS nb_fraudes,
       ROUND(100 * AVG(f.est_fraude), 3) AS taux_fraude_pct
FROM fact_transactions f JOIN dim_client cl ON f.client_id = cl.client_id
GROUP BY cl.etat""", "agg_etat")

save("""
SELECT d.jour_semaine, d.nom_jour, f.heure, COUNT(*) AS nb_transactions,
       SUM(f.est_fraude) AS nb_fraudes, ROUND(100 * AVG(f.est_fraude), 3) AS taux_fraude_pct
FROM fact_transactions f JOIN dim_date d ON f.date_key = d.date_key
GROUP BY d.jour_semaine, d.nom_jour, f.heure""", "agg_heatmap")
