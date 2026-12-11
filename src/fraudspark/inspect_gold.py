"""Vérifications de la couche Gold (sortie = preuve). Lecture seule."""
from fraudspark.common import path, spark_session

spark = spark_session("fraudstream-inspect-gold")
for t in ["fact_transactions", "dim_date", "dim_time", "dim_card", "dim_client", "dim_merchant",
          "cube_fraude", "kpi_daily", "agg_categorie", "agg_etat", "agg_heatmap"]:
    spark.read.format("delta").load(path("gold", t)).createOrReplaceTempView(t)
q = lambda title, sql, n=30: (print(f"\n===== {title} =====\n{sql.strip()}\n"),
                              spark.sql(sql).show(n, truncate=False))

q("1. Intégrité de l'étoile (clés étrangères sans correspondance = 0 attendu)", """
SELECT COUNT(*) AS faits,
       SUM(CASE WHEN d.date_key IS NULL THEN 1 ELSE 0 END)     AS sans_date,
       SUM(CASE WHEN c.card_hash IS NULL THEN 1 ELSE 0 END)    AS sans_carte,
       SUM(CASE WHEN cl.client_id IS NULL THEN 1 ELSE 0 END)   AS sans_client,
       SUM(CASE WHEN m.merchant_id IS NULL THEN 1 ELSE 0 END)  AS sans_commercant
FROM fact_transactions f
LEFT JOIN dim_date d ON f.date_key = d.date_key
LEFT JOIN dim_card c ON f.card_hash = c.card_hash
LEFT JOIN dim_client cl ON f.client_id = cl.client_id
LEFT JOIN dim_merchant m ON f.merchant_id = m.merchant_id""")

q("2. dim_date : couverture", "SELECT MIN(date), MAX(date), COUNT(*) AS jours, SUM(CAST(week_end AS INT)) AS jours_week_end FROM dim_date")

q("3. GROUP BY CUBE : total général (niveau 7 = toutes les colonnes agrégées)", """
SELECT * FROM cube_fraude WHERE niveau_agregation = 7""")

q("4. GROUP BY CUBE : par période de la journée seule (niveau 6)", """
SELECT periode, nb_transactions, nb_fraudes, taux_fraude_pct, montant_fraude
FROM cube_fraude WHERE niveau_agregation = 6 ORDER BY taux_fraude_pct DESC""")

q("5. GROUP BY CUBE : par tranche d'âge seule (niveau 5)", """
SELECT tranche_age, nb_transactions, nb_fraudes, taux_fraude_pct
FROM cube_fraude WHERE niveau_agregation = 5 ORDER BY tranche_age""")

q("6. GROUP BY CUBE : top 10 catégorie x période (niveau 2) par taux de fraude", """
SELECT categorie, periode, nb_transactions, nb_fraudes, taux_fraude_pct
FROM cube_fraude WHERE niveau_agregation = 2 ORDER BY taux_fraude_pct DESC LIMIT 10""")

q("7. Nombre de lignes par niveau d'agrégation du cube", """
SELECT niveau_agregation, COUNT(*) AS lignes FROM cube_fraude GROUP BY 1 ORDER BY 1""")

q("8. agg_categorie (taux de fraude par catégorie)", "SELECT * FROM agg_categorie ORDER BY taux_fraude_pct DESC")

q("9. kpi_daily : 5 jours avec le plus de fraudes", """
SELECT date, nb_transactions, nb_fraudes, taux_fraude_pct, montant_total, montant_fraude,
       panier_moyen, nb_cartes_actives FROM kpi_daily ORDER BY nb_fraudes DESC LIMIT 5""")

q("10. agg_etat : 5 États au plus fort taux (au moins 5 000 transactions)", """
SELECT * FROM agg_etat WHERE nb_transactions >= 5000 ORDER BY taux_fraude_pct DESC LIMIT 5""")
