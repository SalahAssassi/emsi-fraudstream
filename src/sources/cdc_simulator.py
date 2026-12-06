"""Simule l'activité du back-office bancaire : UPDATE sur cartes et clients.

Chaque UPDATE est capté par Debezium (op="u", avec before/after).
Actions : changement de plafond, blocage de carte, déblocage, déménagement d'un client.

Usage : .venv/Scripts/python src/sources/cdc_simulator.py --count 50 --interval 1
        (--count 0 = sans fin, Ctrl+C pour arrêter)
"""
import argparse
import random
import time

from common import pg_connect

PLAFONDS = [1000, 2000, 3000, 5000, 7500, 10000, 15000]


def one_action(cur, rng):
    action = rng.choices(["plafond", "blocage", "deblocage", "demenagement"],
                         weights=[55, 20, 15, 10])[0]
    if action == "plafond":
        cur.execute("""UPDATE cartes SET plafond=%s, updated_at=now()
                       WHERE card_id=(SELECT card_id FROM cartes ORDER BY random() LIMIT 1)
                       RETURNING card_id, plafond""", (rng.choice(PLAFONDS),))
    elif action == "blocage":
        cur.execute("""UPDATE cartes SET statut='bloquee', updated_at=now()
                       WHERE card_id=(SELECT card_id FROM cartes WHERE statut='active'
                                      ORDER BY random() LIMIT 1)
                       RETURNING card_id, statut""")
    elif action == "deblocage":
        cur.execute("""UPDATE cartes SET statut='active', updated_at=now()
                       WHERE card_id=(SELECT card_id FROM cartes WHERE statut='bloquee'
                                      ORDER BY random() LIMIT 1)
                       RETURNING card_id, statut""")
    else:
        # le client déménage dans une ville voisine : on déplace ses coordonnées
        cur.execute("""UPDATE clients SET lat=lat+%s, long=long+%s, updated_at=now()
                       WHERE client_id=(SELECT client_id FROM clients ORDER BY random() LIMIT 1)
                       RETURNING client_id, lat, long""",
                    (round(rng.uniform(-0.5, 0.5), 4), round(rng.uniform(-0.5, 0.5), 4)))
    row = cur.fetchone()
    return action, row


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--count", type=int, default=50)
    ap.add_argument("--interval", type=float, default=1.0, help="secondes entre deux UPDATE")
    ap.add_argument("--seed", type=int, default=None)
    args = ap.parse_args()
    rng = random.Random(args.seed)

    conn = pg_connect()
    conn.autocommit = True                         # 1 UPDATE = 1 transaction = 1 événement CDC
    n = 0
    try:
        with conn.cursor() as cur:
            while args.count == 0 or n < args.count:
                action, row = one_action(cur, rng)
                n += 1
                print(f"[{n}] {action:<13} -> {row}", flush=True)
                time.sleep(args.interval)
    except KeyboardInterrupt:
        pass
    finally:
        conn.close()
    print(f"{n} UPDATE exécutés")


if __name__ == "__main__":
    main()
