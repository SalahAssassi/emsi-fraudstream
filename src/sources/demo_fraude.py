"""Démo : envoie dans Kafka des transactions ciblées sur UNE carte, pour voir naître une alerte.

Scénarios :
  rafale   : 6 achats en ligne de 600 à 1 200 $ en quelques secondes, la nuit (motif attendu : score_ml)
  plafond  : 1 achat supérieur au plafond de la carte (motif attendu : depassement_plafond)
  normal   : 3 petits achats de jour (aucune alerte attendue)
La carte bloquée se démontre avec le CDC : UPDATE cartes SET statut = 'bloquee' ... puis scénario normal.

Usage : .venv/Scripts/python src/sources/demo_fraude.py --client-id 42 --scenario rafale
"""
import argparse
import json
import random
import uuid
from datetime import datetime

from common import kafka_producer, pg_connect, safe_produce

ap = argparse.ArgumentParser()
ap.add_argument("--client-id", type=int, required=True)
ap.add_argument("--scenario", choices=["rafale", "plafond", "normal"], default="rafale")
args = ap.parse_args()

with pg_connect() as conn, conn.cursor() as cur:
    cur.execute("""SELECT k.cc_num, k.plafond, k.statut, c.first_name, c.last_name, c.gender, c.street,
                          c.city, c.state, c.zip, c.lat, c.long, c.city_pop, c.job, c.dob
                   FROM cartes k JOIN clients c USING (client_id) WHERE client_id = %s""", (args.client_id,))
    row = cur.fetchone()
if not row:
    raise SystemExit(f"client {args.client_id} introuvable")
cc, plafond, statut = row[0], float(row[1]), row[2]
rng = random.Random()
now = datetime.now()
if args.scenario == "rafale":
    now = now.replace(hour=rng.choice([0, 1, 2, 3]))   # nuit déjà passée : pas de date future
    tx = [("shopping_net", round(rng.uniform(600, 1200), 2)) for _ in range(6)]
elif args.scenario == "plafond":
    tx = [("shopping_pos", round(plafond + rng.uniform(50, 500), 2))]
else:
    now = now.replace(hour=14)
    tx = [("grocery_pos", round(rng.uniform(5, 60), 2)) for _ in range(3)]

# commerçants réels du jeu de données (présents dans dim_merchant)
MERCHANTS = {"shopping_net": "fraud_Ruecker, Beer and Collier", "shopping_pos": "fraud_Goyette, Howell and Collier",
             "grocery_pos": "fraud_Vandervort-Funk"}
producer = kafka_producer()
lat, lon = float(row[10]), float(row[11])
for i, (cat, amt) in enumerate(tx):
    rec = {"row_idx": "", "trans_date_trans_time": now.replace(second=min(59, now.second + i)).strftime("%Y-%m-%d %H:%M:%S"),
           "cc_num": cc, "merchant": MERCHANTS[cat], "category": cat, "amt": f"{amt:.2f}",
           "first": row[3], "last": row[4], "gender": row[5], "street": row[6], "city": row[7], "state": row[8],
           "zip": row[9], "lat": f"{lat:.4f}", "long": f"{lon:.4f}", "city_pop": str(row[12]), "job": row[13],
           "dob": row[14].isoformat(), "trans_num": uuid.uuid4().hex, "unix_time": str(int(now.timestamp())),
           "merch_lat": f"{lat + rng.uniform(-1, 1):.6f}", "merch_long": f"{lon + rng.uniform(-1, 1):.6f}",
           "is_fraud": "1" if args.scenario != "normal" else "0", "source_file": "demo"}
    safe_produce(producer, "transactions", cc.encode(), json.dumps(rec).encode())
    print(f"envoyé : {rec['trans_num']}  {cat:<13} {amt:>9.2f} $  {rec['trans_date_trans_time']}")
producer.flush()
print(f"carte ****{cc[-4:]} (statut {statut}, plafond {plafond:.2f} $) : {len(tx)} transaction(s), scénario {args.scenario}")
