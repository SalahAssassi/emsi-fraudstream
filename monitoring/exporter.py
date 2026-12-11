"""Exportateur Prometheus de FraudStream (http://<hôte>:9105/metrics).

Métriques exposées (rafraîchies toutes les 15 s dans un thread) :
  fraudstream_kafka_end_offset{topic}            messages écrits dans chaque topic (somme des partitions)
  fraudstream_spark_lag{query,topic}             messages pas encore traités par Bronze
                                                 = offset de fin Kafka - offset du dernier checkpoint Spark
  fraudstream_silver_rows_total                  lignes traitées par Silver
  fraudstream_silver_quarantine_total            lignes envoyées en quarantaine
  fraudstream_silver_latency_seconds{stat}       latence Kafka -> Silver du dernier micro-batch (moy / max)
  fraudstream_score_alerts_total                 alertes publiées par le scoring temps réel
  fraudstream_score_latency_seconds              latence Kafka -> alerte du dernier micro-batch
  fraudstream_score_batch_duration_seconds       durée du dernier micro-batch de scoring
  fraudstream_container_memory_bytes{container}  RAM utilisée par conteneur FraudStream
  fraudstream_container_memory_limit_bytes{container}

Pourquoi un exportateur maison : Spark Structured Streaming ne valide pas ses offsets dans un
groupe de consommateurs Kafka (il les garde dans son checkpoint) ; le « lag » classique
(kafka-exporter) ne le voit donc pas. On compare directement Kafka et le checkpoint.
Dépendances : bibliothèque standard + boto3 (présents dans l'image fraudstream-spark).
"""
import http.client
import json
import socket
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer

import boto3

KAFKA_UI = "http://kafka-ui:8080/api/clusters/fraudstream/topics"
TOPICS = ["transactions", "cdc.public.cartes", "cdc.public.clients", "ref.merchants", "fraud.alerts"]
BRONZE_QUERIES = {"bronze_transactions": ["transactions"],
                  "bronze_cdc": ["cdc.public.cartes", "cdc.public.clients"],
                  "bronze_merchants": ["ref.merchants"]}
BUCKET = "lakehouse"
s3 = boto3.client("s3", endpoint_url="http://minio:9000")
METRICS = {"text": "# en cours d'initialisation\n"}


class DockerSocket(http.client.HTTPConnection):
    """Connexion HTTP sur le socket Unix de Docker (sans dépendance externe)."""
    def __init__(self):
        super().__init__("localhost", timeout=20)

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.connect("/var/run/docker.sock")


def docker_get(path):
    c = DockerSocket()
    c.request("GET", path)
    data = json.loads(c.getresponse().read())
    c.close()
    return data


def kafka_end_offsets():
    out = {}
    for t in TOPICS:
        try:
            with urllib.request.urlopen(f"{KAFKA_UI}/{t}", timeout=10) as r:
                parts = json.load(r)["partitions"]
            out[t] = {str(p["partition"]): p["offsetMax"] for p in parts}
        except Exception:
            pass
    return out


def last_checkpoint_offsets(query):
    """Dernier fichier checkpoints/<query>/offsets/<n> : 3e ligne = {topic: {partition: offset}}."""
    prefix = f"checkpoints/{query}/offsets/"
    keys = [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix)
            for o in p.get("Contents", []) if o["Key"][len(prefix):].isdigit()]
    if not keys:
        return {}
    last = max(keys, key=lambda k: int(k[len(prefix):]))
    lines = s3.get_object(Bucket=BUCKET, Key=last)["Body"].read().decode().splitlines()
    return json.loads(lines[2]) if len(lines) > 2 else {}


CACHE = {}  # métriques de batch déjà lues (les fichiers ne changent plus une fois écrits)


def cached_batches(job):
    prefix = f"metrics/{job}/"
    keys = sorted(o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix)
                  for o in p.get("Contents", []))
    for k in keys:
        if k not in CACHE:
            CACHE[k] = json.loads(s3.get_object(Bucket=BUCKET, Key=k)["Body"].read())
    return [CACHE[k] for k in keys]


def collect():
    lines = []
    m = lambda name, value, labels="": lines.append(f"{name}{{{labels}}} {value}" if labels else f"{name} {value}")
    ends = kafka_end_offsets()
    for t, parts in ends.items():
        m("fraudstream_kafka_end_offset", sum(parts.values()), f'topic="{t}"')
    for q, topics in BRONZE_QUERIES.items():
        try:
            ck = last_checkpoint_offsets(q)
        except Exception:
            ck = {}
        for t in topics:
            if t in ends:
                done = sum(ck.get(t, {}).values()) if ck.get(t) else 0
                m("fraudstream_spark_lag", max(sum(ends[t].values()) - done, 0), f'query="{q}",topic="{t}"')
    sil = cached_batches("silver")
    m("fraudstream_silver_rows_total", sum(b.get("lignes") or 0 for b in sil))
    m("fraudstream_silver_quarantine_total", sum(b.get("quarantaine") or 0 for b in sil))
    if sil:
        m("fraudstream_silver_latency_seconds", sil[-1].get("latence_moy_s") or 0, 'stat="moyenne"')
        m("fraudstream_silver_latency_seconds", sil[-1].get("latence_max_s") or 0, 'stat="max"')
    sc = cached_batches("score")
    m("fraudstream_score_alerts_total", sum(b.get("alertes") or 0 for b in sc))
    if sc:
        m("fraudstream_score_latency_seconds", sc[-1].get("latence_moy_s") or 0)
        m("fraudstream_score_batch_duration_seconds", sc[-1].get("duree_s") or 0)
    try:
        for c in docker_get('/containers/json?filters={"label":["com.docker.compose.project=fraudstream"]}'):
            name = c["Names"][0].lstrip("/")
            st = docker_get(f"/containers/{c['Id']}/stats?stream=false&one-shot=true")
            mem = st.get("memory_stats", {})
            usage = mem.get("usage", 0) - mem.get("stats", {}).get("inactive_file", 0)
            m("fraudstream_container_memory_bytes", usage, f'container="{name}"')
            m("fraudstream_container_memory_limit_bytes", mem.get("limit", 0), f'container="{name}"')
    except Exception as e:
        lines.append(f"# docker indisponible : {e}")
    m("fraudstream_exporter_last_success_timestamp", time.time())
    return "\n".join(lines) + "\n"


def loop():
    while True:
        try:
            METRICS["text"] = collect()
        except Exception as e:
            METRICS["text"] = METRICS["text"] + f"# erreur de collecte : {e}\n"
        time.sleep(15)


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = METRICS["text"].encode()
        self.send_response(200 if self.path.startswith("/metrics") else 404)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    threading.Thread(target=loop, daemon=True).start()
    HTTPServer(("0.0.0.0", 9105), Handler).serve_forever()
