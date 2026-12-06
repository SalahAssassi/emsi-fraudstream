"""Remplit la base source 'bank' avec les 999 clients et cartes réels du dataset.

Chaque INSERT est capté par Debezium -> événements op="c" dans
cdc.public.clients et cdc.public.cartes.

Usage : .venv/Scripts/python src/sources/seed_bank.py [--reset]
"""
import argparse
import random

import pandas as pd
from psycopg2.extras import execute_values

from common import CLIENT_COLUMNS, RAW_DIR, pg_connect

PLAFONDS = [1000, 2000, 3000, 5000, 7500, 10000]


def load_cards() -> pd.DataFrame:
    """Une ligne par carte (cc_num) avec l'identité de son titulaire.
    cc_num et zip sont lus en texte (piège : sinon ils deviennent des nombres)."""
    frames = []
    for name in ("fraudTrain.csv", "fraudTest.csv"):
        frames.append(pd.read_csv(RAW_DIR / name, usecols=["cc_num"] + CLIENT_COLUMNS,
                                  dtype={"cc_num": str, "zip": str}))
    df = pd.concat(frames).drop_duplicates("cc_num").sort_values("cc_num")
    return df.reset_index(drop=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--reset", action="store_true", help="vide les tables avant le chargement")
    args = ap.parse_args()

    cards = load_cards()
    print(f"{len(cards)} cartes / clients uniques lus dans le dataset")
    rng = random.Random(42)                         # plafonds reproductibles

    clients, cartes = [], []
    for i, r in enumerate(cards.itertuples(index=False), start=1):
        clients.append((i, r.first, r.last, r.gender, r.street, r.city, r.state, r.zip,
                        r.lat, r.long, int(r.city_pop), r.job, r.dob))
        cartes.append((r.cc_num, i, rng.choice(PLAFONDS), "active"))

    with pg_connect() as conn, conn.cursor() as cur:
        if args.reset:
            cur.execute("TRUNCATE cartes, clients RESTART IDENTITY")
        execute_values(cur, """
            INSERT INTO clients(client_id, first_name, last_name, gender, street, city, state,
                                zip, lat, long, city_pop, job, dob)
            VALUES %s ON CONFLICT (client_id) DO NOTHING""", clients, page_size=500)
        # client_id fixé explicitement : on recale la séquence SERIAL
        cur.execute("SELECT setval('clients_client_id_seq', (SELECT max(client_id) FROM clients))")
        execute_values(cur, """
            INSERT INTO cartes(cc_num, client_id, plafond, statut)
            VALUES %s ON CONFLICT (cc_num) DO NOTHING""", cartes, page_size=500)
        cur.execute("SELECT (SELECT count(*) FROM clients), (SELECT count(*) FROM cartes)")
        nc, nk = cur.fetchone()
    print(f"Base 'bank' : {nc} clients, {nk} cartes")


if __name__ == "__main__":
    main()
