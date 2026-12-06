"""Publie le référentiel commerçants dans le topic compacté ref.merchants.

Clé = nom brut du commerçant (tel qu'il apparaît dans les transactions),
valeur = fiche JSON. Topic compacté : Kafka garde la dernière fiche par clé,
le topic se comporte comme une table.

Piège du dataset : le préfixe "fraud_" de TOUS les commerçants ne signifie rien.
On publie donc aussi un nom nettoyé (merchant_name) sans ce préfixe.

Usage : .venv/Scripts/python src/sources/publish_merchants.py
"""
import hashlib
import json
from datetime import datetime, timezone

import pandas as pd

from common import RAW_DIR, kafka_producer, safe_produce

TOPIC = "ref.merchants"


def main():
    df = pd.concat(pd.read_csv(RAW_DIR / f, usecols=["merchant", "category"])
                   for f in ("fraudTrain.csv", "fraudTest.csv"))
    # 7 commerçants ont plusieurs catégories : on retient la plus fréquente
    ref = (df.groupby(["merchant", "category"]).size().rename("n").reset_index()
             .sort_values(["merchant", "n"], ascending=[True, False])
             .drop_duplicates("merchant"))
    now = datetime.now(timezone.utc).isoformat()
    producer = kafka_producer()
    for r in ref.itertuples(index=False):
        record = {
            "merchant_id": "M" + hashlib.sha1(r.merchant.encode()).hexdigest()[:10],
            "merchant": r.merchant,
            "merchant_name": r.merchant.removeprefix("fraud_"),
            "category": r.category,
            "updated_at": now,
        }
        safe_produce(producer, TOPIC, r.merchant.encode(), json.dumps(record).encode())
    producer.flush()                                 # obligatoire avant de quitter
    print(f"{len(ref)} commerçants publiés dans {TOPIC}")


if __name__ == "__main__":
    main()
