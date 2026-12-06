"""Générateur de transactions -> topic Kafka 'transactions' (clé = cc_num).

Modes :
  replay     : rejoue fraudTrain.csv puis fraudTest.csv (ordre chronologique conservé)
  synthetic  : produit des transactions synthétiques au MÊME format, pour les cartes
               réelles de la base 'bank' (date = maintenant)
  both       : replay puis synthetic sans fin (scénario démo)
  anomalies  : messages volontairement défectueux + doublons (test qualité / quarantaine)

Format du message : toutes les colonnes du CSV en TEXTE (Bronze = brut ; le typage
est fait en Silver), plus "source_file" (fraudTrain / fraudTest / synthetic).
La 1re colonne du CSV (index sans nom) est conservée sous "row_idx" et supprimée en Silver.

Exemples :
  python src/sources/transaction_generator.py --mode replay                 # tout, débit max
  python src/sources/transaction_generator.py --mode replay --file test --limit 10000 --rate 500
  python src/sources/transaction_generator.py --mode synthetic --rate 20 --duration 60
"""
import argparse
import json
import math
import random
import time
import uuid
from datetime import datetime

import pandas as pd

from common import CSV_COLUMNS, RAW_DIR, kafka_producer, pg_connect, safe_produce

TOPIC = "transactions"
FILES = {"train": ["fraudTrain.csv"], "test": ["fraudTest.csv"],
         "both": ["fraudTrain.csv", "fraudTest.csv"]}


class RateLimiter:
    """Limite le débit à `rate` messages/seconde (0 = pas de limite)."""
    def __init__(self, rate):
        self.rate, self.start, self.n = rate, time.monotonic(), 0

    def tick(self):
        self.n += 1
        if self.rate > 0:
            ahead = self.n / self.rate - (time.monotonic() - self.start)
            if ahead > 0:
                time.sleep(ahead)


def send(producer, record):
    # Clé = cc_num : toutes les transactions d'une carte vont dans la même partition,
    # donc restent ordonnées (indispensable pour les features "par carte").
    safe_produce(producer, TOPIC, record["cc_num"].encode(), json.dumps(record).encode())


# ───────────────────────────── mode replay ─────────────────────────────
def replay(producer, which, limit, rate, report_every):
    sent, rl = 0, RateLimiter(rate)
    for name in FILES[which]:
        source = name.removesuffix(".csv")
        # dtype=str : tout est lu en texte -> cc_num / zip intacts, aucun arrondi.
        # Le parseur CSV gère les virgules entre guillemets ("fraud_Rippin, Kub and Mann").
        reader = pd.read_csv(RAW_DIR / name, dtype=str, keep_default_na=False,
                             header=0, names=CSV_COLUMNS, chunksize=50_000)
        for chunk in reader:
            for rec in chunk.to_dict("records"):
                rec["source_file"] = source
                send(producer, rec)
                sent += 1
                rl.tick()
                if sent % report_every == 0:
                    print(f"  {sent:>9,} messages envoyés ({source})", flush=True)
                if limit and sent >= limit:
                    return sent
    return sent


# ──────────────────────────── mode synthetic ───────────────────────────
def load_synthetic_model():
    """Cartes réelles (depuis PostgreSQL) + commerçants et montants par catégorie (fraudTest)."""
    with pg_connect() as conn, conn.cursor() as cur:
        cur.execute("""SELECT k.cc_num, c.first_name, c.last_name, c.gender, c.street, c.city,
                              c.state, c.zip, c.lat, c.long, c.city_pop, c.job, c.dob
                       FROM cartes k JOIN clients c USING (client_id)""")
        cards = cur.fetchall()
    if not cards:
        raise SystemExit("Base 'bank' vide : lancer d'abord seed_bank.py")
    ref = pd.read_csv(RAW_DIR / "fraudTest.csv", usecols=["merchant", "category", "amt", "is_fraud"])
    legit = ref[ref.is_fraud == 0]
    merchants = ref.groupby("category").merchant.unique().to_dict()
    # Montant ~ log-normal par catégorie, paramètres estimés sur les transactions légitimes
    logamt = legit.assign(l=legit.amt.map(math.log)).groupby("category").l.agg(["mean", "std"])
    return cards, merchants, logamt.to_dict("index")


def synthetic_record(rng, cards, merchants, amt_params, fraud_rate):
    c = rng.choice(cards)
    is_fraud = rng.random() < fraud_rate
    now = datetime.now()
    if is_fraud:
        # Schéma de fraude typique du dataset : achats en ligne / épicerie, montant élevé,
        # souvent la nuit
        category = rng.choice(["shopping_net", "grocery_pos", "misc_net", "shopping_pos"])
        amt = round(rng.uniform(200, 1200), 2)
        if rng.random() < 0.7:
            now = now.replace(hour=rng.choice([22, 23, 0, 1, 2, 3]))
    else:
        category = rng.choice(list(merchants))
        p = amt_params[category]
        amt = round(max(1.0, math.exp(rng.gauss(p["mean"], p["std"]))), 2)
    lat, lon = float(c[8]), float(c[9])
    values = {
        "row_idx": "",
        "trans_date_trans_time": now.strftime("%Y-%m-%d %H:%M:%S"),
        "cc_num": c[0], "merchant": rng.choice(list(merchants[category])), "category": category,
        "amt": f"{amt:.2f}", "first": c[1], "last": c[2], "gender": c[3], "street": c[4],
        "city": c[5], "state": c[6], "zip": c[7], "lat": f"{lat:.4f}", "long": f"{lon:.4f}",
        "city_pop": str(c[10]), "job": c[11], "dob": c[12].isoformat(),
        "trans_num": uuid.uuid4().hex, "unix_time": str(int(now.timestamp())),
        # comme dans le dataset : commerçant situé à +/- 1 degré du client
        "merch_lat": f"{lat + rng.uniform(-1, 1):.6f}", "merch_long": f"{lon + rng.uniform(-1, 1):.6f}",
        "is_fraud": "1" if is_fraud else "0",
        "source_file": "synthetic",
    }
    return values


def synthetic(producer, rate, duration, fraud_rate, seed, report_every):
    rng = random.Random(seed)
    cards, merchants, amt_params = load_synthetic_model()
    print(f"Mode synthétique : {len(cards)} cartes, {rate} tx/s, taux de fraude {fraud_rate:.2%}")
    rl, sent, t0 = RateLimiter(rate), 0, time.monotonic()
    try:
        while duration == 0 or time.monotonic() - t0 < duration:
            send(producer, synthetic_record(rng, cards, merchants, amt_params, fraud_rate))
            sent += 1
            rl.tick()
            if sent % report_every == 0:
                print(f"  {sent:>9,} transactions synthétiques envoyées", flush=True)
    except KeyboardInterrupt:
        pass
    return sent


# ──────────────────────────── mode anomalies ───────────────────────────
CORRUPTIONS = {
    # nom : fonction qui abîme un enregistrement valide
    "montant_negatif":    lambda r: r.update(amt="-12.50"),
    "montant_texte":      lambda r: r.update(amt="douze"),
    "cc_num_invalide":    lambda r: r.update(cc_num="12AB34"),
    "trans_num_absent":   lambda r: r.pop("trans_num"),
    "date_impossible":    lambda r: r.update(trans_date_trans_time="2020-13-45 99:00:00"),
    "categorie_inconnue": lambda r: r.update(category="crypto_casino"),
    "latitude_invalide":  lambda r: r.update(lat="123.4567"),
    "genre_invalide":     lambda r: r.update(gender="X"),
    "label_invalide":     lambda r: r.update(is_fraud="2"),
}


def anomalies(producer, count, n_duplicates, seed):
    """Envoie `count` messages défectueux (types en rotation) + 1 JSON illisible,
    puis `n_duplicates` transactions valides envoyées DEUX fois chacune."""
    rng = random.Random(seed)
    cards, merchants, amt_params = load_synthetic_model()
    kinds = list(CORRUPTIONS)
    stats = {}
    for i in range(count):
        rec = synthetic_record(rng, cards, merchants, amt_params, 0.0)
        kind = kinds[i % len(kinds)]
        CORRUPTIONS[kind](rec)
        rec["source_file"] = "anomalie"
        key = (rec.get("cc_num") or "inconnu").encode()
        safe_produce(producer, TOPIC, key, json.dumps(rec).encode())
        stats[kind] = stats.get(kind, 0) + 1
    safe_produce(producer, TOPIC, b"inconnu", b'{"trans_num": "json casse", amt: }')
    stats["json_illisible"] = 1
    for _ in range(n_duplicates):
        rec = synthetic_record(rng, cards, merchants, amt_params, 0.0)
        rec["source_file"] = "doublon"
        send(producer, rec)
        send(producer, rec)                     # même trans_num envoyé deux fois
    stats["doublons_envoyes_2x"] = n_duplicates
    for k, v in stats.items():
        print(f"  {k:<22} {v}")
    return count + 1 + 2 * n_duplicates


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mode", choices=["replay", "synthetic", "both", "anomalies"], default="replay")
    ap.add_argument("--file", choices=list(FILES), default="both", help="fichiers rejoués")
    ap.add_argument("--limit", type=int, default=0, help="nb max de lignes rejouées (0 = tout)")
    ap.add_argument("--rate", type=float, default=0, help="messages/s (0 = max)")
    ap.add_argument("--duration", type=float, default=0, help="durée du mode synthétique en s (0 = infini)")
    ap.add_argument("--fraud-rate", type=float, default=0.005)
    ap.add_argument("--seed", type=int, default=None)
    ap.add_argument("--count", type=int, default=90, help="mode anomalies : nb de messages défectueux")
    ap.add_argument("--duplicates", type=int, default=20, help="mode anomalies : nb de doublons")
    ap.add_argument("--report-every", type=int, default=100_000)
    args = ap.parse_args()

    producer = kafka_producer()
    t0, total = time.time(), 0
    try:
        if args.mode in ("replay", "both"):
            total += replay(producer, args.file, args.limit, args.rate, args.report_every)
        if args.mode == "anomalies":
            total += anomalies(producer, args.count, args.duplicates, args.seed)
        if args.mode in ("synthetic", "both"):
            srate = args.rate if args.mode == "synthetic" else (args.rate or 10)
            total += synthetic(producer, srate, args.duration, args.fraud_rate, args.seed,
                               args.report_every if args.mode == "replay" else min(args.report_every, 1000))
    finally:
        # flush() OBLIGATOIRE : sinon les messages encore en mémoire tampon sont perdus
        remaining = producer.flush(60)
        dt = time.time() - t0
        print(f"Terminé : {total:,} messages en {dt:.1f} s ({total / max(dt, 1e-9):,.0f} msg/s), "
              f"non livrés après flush : {remaining}")


if __name__ == "__main__":
    main()
