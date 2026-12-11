"""Droit à l'effacement (RGPD, article 17) : supprime toutes les données d'un client.

Usage :
  spark-submit src/fraudspark/erase_client.py --client-id 1000            # simulation : compte seulement
  spark-submit src/fraudspark/erase_client.py --client-id 1000 --execute  # effacement réel
  ... --execute --vacuum   # + suppression PHYSIQUE des anciens fichiers Delta (sinon le time travel
                           #   permettrait encore de relire les lignes effacées pendant 7 jours)

Étapes :
  1. Source (PostgreSQL bank) : lecture des cartes du client, puis DELETE cartes + client.
     Debezium publie ces suppressions (op = 'd') ; Silver les appliquera aussi au prochain passage.
  2. Lakehouse Delta : DELETE dans toutes les tables qui contiennent une donnée de ce client,
     identifié par client_id, cc_num (Bronze, en clair) ou card_hash (Silver/Gold, pseudonymisé).
  3. Journal d'audit SANS donnée personnelle : s3a://lakehouse/governance/erasures/ (empreinte du
     client_id, nombre de lignes effacées par table, date).
Les agrégats anonymes (cube, KPI journaliers) sont conservés : ils ne permettent pas de réidentifier.

LIMITE DOCUMENTÉE (registre RGPD) : le journal Kafka `transactions` (rétention infinie, nécessaire au
rejeu Kappa) contient encore les messages bruts ; Kafka ne permet pas d'effacer un message isolé.
Solution de production : chiffrement par client (crypto-shredding) ou pseudonymisation dès le producteur.
"""
import argparse
import hashlib
import json
import os
import time

import psycopg2
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from fraudspark.common import path, spark_session, table_exists
from fraudspark.silver import SALT

ap = argparse.ArgumentParser()
ap.add_argument("--client-id", type=int, required=True)
ap.add_argument("--execute", action="store_true", help="effectue l'effacement (sinon simulation)")
ap.add_argument("--vacuum", action="store_true", help="VACUUM 0 h des tables touchées (irréversible)")
args = ap.parse_args()

pg = psycopg2.connect(host="postgres", port=5432, dbname=os.getenv("POSTGRES_DB", "bank"),
                      user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"])
with pg.cursor() as cur:
    cur.execute("SELECT cc_num FROM cartes WHERE client_id = %s", (args.client_id,))
    cc_nums = [r[0] for r in cur.fetchall()]
    cur.execute("SELECT count(*) FROM clients WHERE client_id = %s", (args.client_id,))
    client_existe = cur.fetchone()[0] == 1
if not client_existe and not cc_nums:
    print(f"[effacement] client {args.client_id} absent de PostgreSQL : recherche des restes dans le lakehouse")
mode = "EFFACEMENT" if args.execute else "SIMULATION"
print(f"[effacement] {mode} — client {args.client_id} : {len(cc_nums)} carte(s) dans la source")

spark = spark_session("fraudstream-erase-client")
hashes = [hashlib.sha256((SALT + c).encode()).hexdigest() for c in cc_nums]
cid = str(args.client_id)
in_cards = (lambda col: F.col(col).isin(hashes)) if hashes else (lambda col: F.lit(False))
cdc_client = (F.coalesce(F.get_json_object("value", "$.after.client_id"),
                         F.get_json_object("value", "$.before.client_id")) == cid)

# (couche, table, condition d'appartenance au client)
CIBLES = [
    ("bronze", "transactions", F.col("key").isin(cc_nums) if cc_nums else F.lit(False)),
    ("bronze", "cdc", cdc_client),
    ("silver", "transactions", in_cards("card_hash")),
    ("silver", "cartes", F.col("client_id") == args.client_id),
    ("silver", "clients", F.col("client_id") == args.client_id),
    ("gold", "dim_card", F.col("client_id") == args.client_id),
    ("gold", "dim_client", F.col("client_id") == args.client_id),
    ("gold", "fact_transactions", in_cards("card_hash")),
    ("gold", "features_transactions", in_cards("card_hash")),
    ("gold", "fraud_alerts", in_cards("card_hash")),
]
# quarantaine : PAN masqué seulement -> rattachée par trans_num des transactions Bronze du client
trans_nums = []
if cc_nums and table_exists(spark, path("bronze", "transactions")):
    trans_nums = [r[0] for r in spark.read.format("delta").load(path("bronze", "transactions"))
                  .filter(F.col("key").isin(cc_nums))
                  .select(F.get_json_object("value", "$.trans_num")).distinct().collect() if r[0]]
CIBLES.append(("silver", "transactions_rejected",
               F.col("trans_num").isin(trans_nums) if trans_nums else F.lit(False)))

bilan = {}
for layer, table, cond in CIBLES:
    p = path(layer, table)
    if not table_exists(spark, p):
        continue
    n = spark.read.format("delta").load(p).filter(cond).count()
    bilan[f"{layer}.{table}"] = n
    if args.execute and n:
        DeltaTable.forPath(spark, p).delete(cond)
        if args.vacuum:
            spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
            DeltaTable.forPath(spark, p).vacuum(0)
    print(f"[effacement]   {layer}.{table:<24} {n:>7,} ligne(s) {'effacée(s)' if args.execute else 'à effacer'}")

if args.execute:
    with pg, pg.cursor() as cur:            # source : après Delta (si Delta échoue, on peut relancer)
        cur.execute("DELETE FROM cartes WHERE client_id = %s", (args.client_id,))
        n_cartes = cur.rowcount
        cur.execute("DELETE FROM clients WHERE client_id = %s", (args.client_id,))
        n_clients = cur.rowcount
    bilan["postgres.cartes"], bilan["postgres.clients"] = n_cartes, n_clients
    print(f"[effacement]   postgres : {n_cartes} carte(s), {n_clients} client supprimé(s) (propagé par CDC)")
    audit = {"empreinte_client": hashlib.sha256((SALT + "client:" + cid).encode()).hexdigest(),
             "date": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "vacuum": args.vacuum,
             "lignes_effacees": bilan,
             "non_efface": "journal Kafka 'transactions' (limite documentée dans le registre RGPD)"}
    (spark.createDataFrame([(json.dumps(audit),)], "audit string").coalesce(1)
     .write.mode("append").text(f"{path('governance', 'erasures')}"))
    print(f"[effacement] journal d'audit écrit (sans donnée personnelle) : {json.dumps(audit)}")
pg.close()
