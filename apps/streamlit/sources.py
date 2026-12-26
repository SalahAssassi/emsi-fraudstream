"""Accès aux données de l'interface : toutes les lectures passent par ce fichier.

  - Gold (Delta sur MinIO)   : delta-rs + DuckDB, sans Spark ni JVM, compte MinIO en lecture seule ;
  - volumes Bronze / Silver  : compteurs numRecords du journal Delta (aucune ligne de données lue) ;
  - MLflow                   : API REST ;
  - Kafka                    : offsets seulement, jamais le contenu des messages (PAN en clair).

Aucune valeur n'est fabriquée : si une source ne répond pas, on lève SourceIndisponible et la page
affiche « données non disponibles ».
"""
import os
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import duckdb
import pandas as pd
import pyarrow.dataset as ds
import requests
import streamlit as st
import yaml
from deltalake import DeltaTable
from deltalake.exceptions import TableNotFoundError

BUCKET = os.getenv("LAKE_BUCKET", "lakehouse")
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
MLFLOW = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
MODELE = "fraudstream-detecteur-fraude"
EXPERIENCE = "fraudstream-fraude"
CATALOGUE = os.getenv("CATALOGUE", "/governance/catalogue/catalogue.yaml")
TOPICS = ["transactions", "cdc.public.clients", "cdc.public.cartes", "ref.merchants", "fraud.alerts"]
TABLES_COUCHES = [("bronze", "transactions"), ("bronze", "cdc"), ("bronze", "merchants"),
                  ("silver", "transactions"), ("silver", "transactions_rejected"), ("silver", "cartes"),
                  ("silver", "clients"), ("silver", "merchants"), ("gold", "fact_transactions"),
                  ("gold", "features_transactions"), ("gold", "fraud_alerts"), ("gold", "kpi_daily"),
                  ("gold", "cube_fraude")]
# Colonnes jamais chargées : valeurs brutes rejetées (details) et identifiants inutiles à l'écran.
COLONNES_EXCLUES = {"details", "card_hash", "client_id"}


class SourceIndisponible(Exception):
    """Source arrêtée ou table absente ; `profil` indique ce qu'il faut lancer (None : fichier absent)."""
    def __init__(self, source, profil="core"):
        super().__init__(source)
        self.source, self.profil = source, profil


# ───────────────────────────── Delta Lake (MinIO) ─────────────────────────────
def ouvrir(couche, table):
    """Ouvre une table Delta : ne lit que son journal (_delta_log), pas les données."""
    hote, port = S3_ENDPOINT.split("//")[1].split(":")
    if not port_ouvert(hote, int(port)):          # évite les longues relances du client S3
        raise SourceIndisponible("MinIO")
    try:
        return DeltaTable(f"s3://{BUCKET}/{couche}/{table}", storage_options={
            "AWS_ENDPOINT_URL": S3_ENDPOINT, "AWS_ALLOW_HTTP": "true", "AWS_REGION": "us-east-1",
            "AWS_ACCESS_KEY_ID": os.getenv("MINIO_RESTITUTION_USER", ""),
            "AWS_SECRET_ACCESS_KEY": os.getenv("MINIO_RESTITUTION_PASSWORD", "")})
    except TableNotFoundError as e:
        raise SourceIndisponible(f"table {couche}.{table}", "core + spark") from e
    except Exception as e:
        print(f"[sources] {couche}.{table} : {type(e).__name__}: {e}", flush=True)
        raise SourceIndisponible(f"table {couche}.{table}") from e


@st.cache_data(ttl=300, max_entries=20, show_spinner="Lecture de la table Delta…")
def table(couche, nom):
    """Petite table (agrégats, alertes, qualité) chargée en entier dans pandas."""
    jeu = ouvrir(couche, nom).to_pyarrow_dataset()
    try:
        return jeu.to_table(columns=[c for c in jeu.schema.names if c not in COLONNES_EXCLUES]).to_pandas()
    except OSError as e:                          # MinIO arrêté pendant la lecture
        raise SourceIndisponible(f"table {couche}.{nom}") from e


@st.cache_resource
def verrou_cube():
    """Un seul calcul sur la table de faits à la fois : la mémoire reste bornée."""
    return threading.Lock()


@st.cache_data(ttl=600, max_entries=30, show_spinner="Calcul du cube sur gold.fact_transactions…")
def cube(axes, categories, etats, debut, fin):
    """GROUP BY CUBE exécuté par DuckDB sur le schéma en étoile (fait + dimensions).

    Seules les colonnes utiles du fait sont lues dans les fichiers Parquet. Les valeurs des filtres
    sont passées en paramètres ; `axes` vient d'une liste fermée (AXES_CUBE).
    """
    axes = [a for a in axes if a in AXES_CUBE]
    selection = ", ".join(f"{AXES_CUBE[a]} AS {a}" for a in axes)
    colonnes = ", ".join(axes)
    with verrou_cube(), duckdb.connect(config={"memory_limit": "160MB", "threads": 2}) as con:
        for t in ["dim_client", "dim_time", "dim_date"]:
            con.register(t, ouvrir("gold", t).to_pyarrow_dataset())
        # Lecture du fait par petits lots, fichier par fichier : la mémoire ne dépend pas de sa taille.
        con.register("fact_transactions", ouvrir("gold", "fact_transactions").to_pyarrow_dataset().scanner(
            columns=["date_key", "heure", "client_id", "categorie", "montant", "est_fraude"],
            filter=(ds.field("date_key") >= debut) & (ds.field("date_key") <= fin),
            batch_size=50_000, batch_readahead=2, fragment_readahead=1))
        requete = f"""
            WITH base AS (
              SELECT {selection}, f.montant, f.est_fraude
              FROM fact_transactions f
              JOIN dim_client c ON f.client_id = c.client_id
              JOIN dim_time   h ON f.heure = h.heure
              JOIN dim_date   d ON f.date_key = d.date_key
              WHERE (len($categories) = 0 OR list_contains($categories, f.categorie))
                AND (len($etats) = 0 OR list_contains($etats, c.etat)))
            SELECT {colonnes}, GROUPING_ID({colonnes})        AS niveau,
                   COUNT(*)                                   AS nb_transactions,
                   CAST(SUM(est_fraude) AS BIGINT)            AS nb_fraudes,
                   100 * AVG(est_fraude)                      AS taux_fraude_pct,
                   CAST(SUM(montant) AS DOUBLE)               AS montant_total,
                   CAST(SUM(montant * est_fraude) AS DOUBLE)  AS montant_fraude
            FROM base GROUP BY CUBE ({colonnes})"""
        try:
            return con.execute(requete, {"categories": list(categories), "etats": list(etats)}).df()
        except (duckdb.Error, OSError) as e:
            print(f"[sources] cube : {type(e).__name__}: {e}", flush=True)
            raise SourceIndisponible("calcul du cube sur gold.fact_transactions") from e


AXES_CUBE = {"categorie": "f.categorie", "etat": "c.etat", "tranche_age": "c.tranche_age",
             "periode": "h.periode", "annee": "d.annee"}


@st.cache_data(ttl=20, max_entries=2, show_spinner=False)
def volumes():
    """Lignes par table = somme des numRecords du journal Delta."""
    def compter(cible):
        try:
            t = ouvrir(*cible)
            n = t.count()
            derniere = next(iter(t.history(1)))
            quand = datetime.fromtimestamp(derniere["timestamp"] / 1000, timezone.utc)
            return {"couche": cible[0], "table": cible[1], "lignes": n, "version": t.version(),
                    "derniere_ecriture": quand}
        except SourceIndisponible as e:
            if e.source == "MinIO":
                raise
            return {"couche": cible[0], "table": cible[1], "lignes": None, "version": None,
                    "derniere_ecriture": None}
    with ThreadPoolExecutor(4) as pool:
        return pd.DataFrame(list(pool.map(compter, TABLES_COUCHES)))


# ───────────────────────────── MLflow ─────────────────────────────
@st.cache_data(ttl=120, max_entries=2, show_spinner="Lecture de MLflow…")
def mlflow_runs():
    """(runs terminés, modèle en production) via l'API REST de MLflow."""
    api = f"{MLFLOW}/api/2.0/mlflow"
    try:
        r = requests.get(f"{api}/experiments/get-by-name", params={"experiment_name": EXPERIENCE}, timeout=5)
        r.raise_for_status()
        exp = r.json()["experiment"]["experiment_id"]
        r = requests.post(f"{api}/runs/search", timeout=10, json={
            "experiment_ids": [exp], "max_results": 100, "filter": "attributes.status = 'FINISHED'"})
        r.raise_for_status()
        runs = r.json().get("runs", [])
        r = requests.get(f"{api}/registered-models/alias", params={"name": MODELE, "alias": "production"}, timeout=5)
        prod = r.json().get("model_version") if r.ok else None
    except (requests.RequestException, KeyError, ValueError) as e:
        raise SourceIndisponible("MLflow", "core + mlops") from e
    lignes = []
    for run in runs:
        d = run["data"]
        params = {p["key"]: p["value"] for p in d.get("params", [])}
        tags = {t["key"]: t["value"] for t in d.get("tags", [])}
        lignes.append({"run_id": run["info"]["run_id"], "modele": params.get("modele"),
                       "session": tags.get("session"),
                       "debut": pd.to_datetime(run["info"]["start_time"], unit="ms"),
                       "features": params.get("features"), "split_cutoff": params.get("split_cutoff"),
                       **{m["key"]: m["value"] for m in d.get("metrics", [])}})
    if prod:
        prod = {"version": prod["version"], "run_id": prod["run_id"],
                **{t["key"]: t["value"] for t in prod.get("tags", [])}}
    return pd.DataFrame(lignes), prod


# ───────────────────────────── Kafka ─────────────────────────────
def offsets():
    """Par topic : messages écrits depuis l'origine, encore conservés, et écrits dans la dernière heure."""
    from confluent_kafka import Consumer, KafkaException, TopicPartition
    hote, port = KAFKA_BOOTSTRAP.split(":")
    if not port_ouvert(hote, int(port)):
        raise SourceIndisponible("Kafka")
    # Groupe jamais validé (aucun commit) : la lecture des offsets ne perturbe aucun consommateur.
    c = Consumer({"bootstrap.servers": KAFKA_BOOTSTRAP, "group.id": "fraudstream-streamlit",
                  "enable.auto.commit": False, "log_level": 0})
    try:
        existants = c.list_topics(timeout=5).topics
        il_y_a_1h = int((time.time() - 3600) * 1000)
        lignes = []
        for t in TOPICS:
            if t not in existants:
                continue
            parts = list(existants[t].partitions)
            bornes = {p: c.get_watermark_offsets(TopicPartition(t, p), timeout=5) for p in parts}
            depuis = c.offsets_for_times([TopicPartition(t, p, il_y_a_1h) for p in parts], timeout=5)
            recents = sum(bornes[tp.partition][1] - tp.offset for tp in depuis if tp.offset >= 0)
            lignes.append({"topic": t, "partitions": len(parts), "ecrits": sum(h for _, h in bornes.values()),
                           "conserves": sum(h - b for b, h in bornes.values()), "derniere_heure": recents})
        return pd.DataFrame(lignes)
    except KafkaException as e:
        raise SourceIndisponible("Kafka") from e
    finally:
        c.close()


# ───────────────────────────── Disponibilité des composants ─────────────────────────────
def port_ouvert(hote, port, delai=2):
    try:
        with socket.create_connection((hote, port), timeout=delai):
            return True
    except OSError:
        return False


def _http(url):
    try:
        return requests.get(url, timeout=3).ok
    except requests.RequestException:
        return False


def _debezium():
    """Le connecteur doit être actif, pas seulement le serveur Kafka Connect."""
    try:
        connecteurs = requests.get("http://connect:8083/connectors?expand=status", timeout=3).json()
        etats = [t["state"] for c in connecteurs.values() for t in c["status"]["tasks"]]
        return bool(etats) and all(e == "RUNNING" for e in etats)
    except (requests.RequestException, ValueError, KeyError, TypeError):
        return False


def _conteneur(nom):
    """Spark n'écoute sur aucun port entre deux jobs : le DNS de Docker ne connaît que les conteneurs démarrés."""
    try:
        return bool(socket.gethostbyname(nom))
    except OSError:
        return False


COMPOSANTS = [
    ("Kafka", "Journal d'événements", "core", lambda: port_ouvert("kafka", 9092)),
    ("PostgreSQL", "Base source clients / cartes", "core", lambda: port_ouvert("postgres", 5432)),
    ("Debezium", "CDC, connecteur actif", "core", _debezium),
    ("MinIO", "Stockage du lakehouse", "core", lambda: _http("http://minio:9000/minio/health/live")),
    ("Kafka UI", "Exploration des topics", "core", lambda: _http("http://kafka-ui:8080/actuator/health")),
    ("Spark", "Jobs Bronze, Silver, Gold, ML", "spark", lambda: _conteneur("spark")),
    ("MLflow", "Suivi et registre des modèles", "mlops", lambda: _http("http://mlflow:5000/health")),
    ("Airflow", "Orchestration des DAG", "mlops", lambda: _http("http://airflow:8080/health")),
    ("Superset", "Analyse libre-service", "viz", lambda: _http("http://superset:8088/health")),
    ("Prometheus", "Collecte des métriques", "viz", lambda: _http("http://prometheus:9090/-/healthy")),
    ("Grafana", "Supervision technique", "viz", lambda: _http("http://grafana:3000/api/health")),
]


@st.cache_data(ttl=15, max_entries=1, show_spinner="Test des composants…")
def etat_composants():
    with ThreadPoolExecutor(len(COMPOSANTS)) as pool:
        oks = list(pool.map(lambda c: c[3](), COMPOSANTS))
    return [{"nom": n, "role": r, "profil": p, "ok": ok} for (n, r, p, _), ok in zip(COMPOSANTS, oks)]


@st.cache_data(ttl=600, max_entries=1)
def catalogue():
    try:
        with open(CATALOGUE, encoding="utf-8") as f:
            return yaml.safe_load(f)
    except OSError as e:
        raise SourceIndisponible("catalogue governance/catalogue/catalogue.yaml", None) from e
