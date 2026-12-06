"""Fonctions communes aux scripts sources (Windows -> conteneurs Docker).

Les secrets sont lus dans .env par python-dotenv au moment de l'exécution :
ils ne sont jamais écrits dans le code ni affichés.
"""
import os
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]          # racine du projet
RAW_DIR = ROOT / "data" / "raw"
load_dotenv(ROOT / ".env")                           # n'écrase pas l'environnement existant

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")   # listener EXTERNAL
PG_HOST = os.getenv("PG_HOST", "localhost")
PG_PORT = int(os.getenv("PG_PORT", "5436"))          # 5432 est pris par le PostgreSQL Windows

# Colonnes du CSV Kaggle dans l'ordre (la 1re, sans nom, est un index -> "row_idx")
CSV_COLUMNS = [
    "row_idx", "trans_date_trans_time", "cc_num", "merchant", "category", "amt",
    "first", "last", "gender", "street", "city", "state", "zip", "lat", "long",
    "city_pop", "job", "dob", "trans_num", "unix_time", "merch_lat", "merch_long",
    "is_fraud",
]
CLIENT_COLUMNS = ["first", "last", "gender", "street", "city", "state", "zip",
                  "lat", "long", "city_pop", "job", "dob"]


def pg_connect():
    """Connexion à la base source 'bank' (identifiants issus de .env)."""
    import psycopg2
    return psycopg2.connect(
        host=PG_HOST, port=PG_PORT,
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        dbname=os.environ["POSTGRES_DB"],
    )


def kafka_producer(**extra):
    """Producteur Kafka fiable : acks=all + idempotence (pas de doublon en cas de retry)."""
    from confluent_kafka import Producer
    conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "lz4",      # divise la taille sur disque
        "linger.ms": 50,                # regroupe les messages en lots
        "batch.size": 256 * 1024,
        "queue.buffering.max.messages": 500_000,
    }
    conf.update(extra)
    return Producer(conf)


def safe_produce(producer, topic, key, value):
    """produce() avec gestion de la file pleine (BufferError) : on vide puis on réessaie."""
    while True:
        try:
            producer.produce(topic, key=key, value=value)
            producer.poll(0)
            return
        except BufferError:
            producer.poll(0.5)
