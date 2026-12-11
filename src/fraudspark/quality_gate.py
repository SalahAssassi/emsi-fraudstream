"""Porte qualité du DAG quotidien : échoue (code 1) si la qualité de Silver est insuffisante.

Critères (paramétrables) :
  - taux de quarantaine global <= --max-rejet-pct (défaut 1 %)
  - pour chaque expectation Great Expectations, taux de valeurs non conformes PONDÉRÉ PAR LE VOLUME
    sur les micro-batchs validés pendant les --fenetre-heures dernières heures (défaut 24 h)
    <= 100 - --min-succes-pct (défaut 1 %)

Pourquoi pondérer (D36) : la première version prenait le pire micro-batch ; un batch de 38 lignes
(injection d'anomalies, preuve 10) pesait autant qu'un batch de 253 678 lignes et bloquait la chaîne
alors que Silver était sain. Somme des non-conformes / somme des lignes = vrai taux de la période.
Usage : spark-submit src/fraudspark/quality_gate.py [--max-rejet-pct 1] [--min-succes-pct 99] [--fenetre-heures 24]
"""
import argparse
import sys

from pyspark.sql import functions as F

from fraudspark.common import path, spark_session

ap = argparse.ArgumentParser()
ap.add_argument("--max-rejet-pct", type=float, default=1.0)
ap.add_argument("--min-succes-pct", type=float, default=99.0)
ap.add_argument("--fenetre-heures", type=float, default=24.0)
args = ap.parse_args()
seuil = 100 - args.min_succes_pct

spark = spark_session("fraudstream-quality-gate")
ok = spark.read.format("delta").load(path("silver", "transactions")).count()
rej = spark.read.format("delta").load(path("silver", "transactions_rejected")).count()
taux = 100.0 * rej / max(ok + rej, 1)
print(f"[qualite] valides={ok:,} quarantaine={rej:,} taux_rejet={taux:.4f} % (max {args.max_rejet_pct} %)")

q = (spark.read.format("delta").load(path("silver", "quality_results"))
     .filter(F.col("validated_at") >= F.current_timestamp() - F.expr(f"INTERVAL {int(args.fenetre_heures * 3600)} SECONDS")))
par_exp = (q.groupBy("expectation", "column")
            .agg(F.sum("unexpected_count").alias("non_conformes"), F.sum("element_count").alias("lignes"),
                 F.countDistinct("batch_id").alias("batchs"))
            .withColumn("pct", 100.0 * F.col("non_conformes") / F.greatest(F.col("lignes"), F.lit(1)))
            .orderBy(F.desc("pct")))
rows = par_exp.collect()
if not rows:
    print(f"[qualite] aucun micro-batch validé dans les {args.fenetre_heures:g} dernières heures")
    pire = 0.0
else:
    batchs = q.select("batch_id").distinct().count()
    print(f"[qualite] {batchs} micro-batch(s) GE sur {args.fenetre_heures:g} h ; 3 pires expectations (pondérées) :")
    for r in rows[:3]:
        print(f"[qualite]   {r['expectation']}({r['column']}) : {r['non_conformes']:,} / {r['lignes']:,} "
              f"= {r['pct']:.4f} % (max {seuil:.1f} %)")
    pire = rows[0]["pct"]

if taux > args.max_rejet_pct or pire > seuil:
    print("[qualite] ÉCHEC : la chaîne s'arrête avant Gold")
    sys.exit(1)
print("[qualite] OK")
