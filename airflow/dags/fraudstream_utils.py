"""Fonctions communes aux DAG FraudStream.

Les jobs Spark sont exécutés DANS le conteneur `fraudstream-spark-1` (équivalent d'un
`docker exec ... spark-submit`) grâce à l'API Docker (socket monté en lecture dans Airflow).
Avantage : même image, mêmes montages, mêmes commandes qu'à la main ; aucun conteneur créé.
"""
import logging

import docker
import requests
from airflow.exceptions import AirflowException

SPARK_CONTAINER = "fraudstream-spark-1"
log = logging.getLogger(__name__)


def spark_submit(script, args=(), env=None, driver_memory="2g"):
    """Lance `spark-submit --driver-memory X src/fraudspark/<script> args...` et relaie les logs.
    Lève une erreur Airflow (tâche en échec) si le code de retour est non nul."""
    client = docker.from_env()
    container = client.containers.get(SPARK_CONTAINER)
    if container.status != "running":
        raise AirflowException(f"{SPARK_CONTAINER} n'est pas démarré (profil spark)")
    cmd = ["spark-submit", "--driver-memory", driver_memory, f"src/fraudspark/{script}", *args]
    log.info("Commande : %s  (env : %s)", " ".join(cmd), env or {})
    exec_id = client.api.exec_create(container.id, cmd, environment=env or {},
                                     workdir="/opt/fraudstream")["Id"]
    for chunk in client.api.exec_start(exec_id, stream=True):
        for line in chunk.decode(errors="replace").splitlines():
            if line.strip() and " WARN " not in line:
                log.info(line)
    code = client.api.exec_inspect(exec_id)["ExitCode"]
    if code != 0:
        raise AirflowException(f"{script} a échoué (code {code})")


def run_in_spark_container(cmd):
    """Commande shell simple dans le conteneur Spark (ex. arrêter les flux)."""
    client = docker.from_env()
    res = client.containers.get(SPARK_CONTAINER).exec_run(["bash", "-c", cmd])
    log.info("%s -> code %s\n%s", cmd, res.exit_code, res.output.decode(errors="replace"))
    return res.exit_code


def controle_flux(**_):
    """Contrôle de santé des flux : connecteur Debezium, offsets Kafka, conteneur Spark."""
    st = requests.get("http://connect:8083/connectors/pg-bank-cdc/status", timeout=10).json()
    etats = [st["connector"]["state"]] + [t["state"] for t in st["tasks"]]
    log.info("Debezium pg-bank-cdc : %s", etats)
    if any(e != "RUNNING" for e in etats):
        raise AirflowException(f"Connecteur CDC non opérationnel : {etats}")
    totaux = {}
    for topic in ("transactions", "cdc.public.cartes", "cdc.public.clients", "ref.merchants"):
        r = requests.get(f"http://kafka-ui:8080/api/clusters/fraudstream/topics/{topic}", timeout=10).json()
        totaux[topic] = sum(p["offsetMax"] for p in r["partitions"])
    log.info("Messages par topic (offsets de fin) : %s", totaux)
    if totaux["transactions"] == 0:
        raise AirflowException("Topic transactions vide")
    if docker.from_env().containers.get(SPARK_CONTAINER).status != "running":
        raise AirflowException("Conteneur Spark arrêté")
    return totaux
