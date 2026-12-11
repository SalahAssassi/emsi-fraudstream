"""DAG de rejeu Kappa (déclenchement manuel).

Principe Kappa : pour changer la logique de traitement, on ne maintient PAS une 2e chaîne batch
(Lambda) ; on rejoue le journal Kafka depuis le début avec le nouveau code, dans des tables
versionnées (_v2), puis on compare avec la version en service (v1) avant de basculer.

Étapes : arrêt des flux -> nouveau checkpoint (remise à zéro de _v2) -> rejeu Bronze depuis
`earliest` -> Silver (avec la nouvelle règle qualité) -> Gold -> comparaison v1 / v2.

Paramètres : suffix (défaut _v2), amt_max (nouvelle règle : montant maximal accepté, défaut 5000).
"""
from datetime import datetime

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

from fraudstream_utils import run_in_spark_container, spark_submit


def arret_flux(**_):
    # arrête les jobs streaming continus éventuels (code 1 = aucun processus : normal)
    run_in_spark_container("pkill -f 'trigger continuous' || true; pkill -f 'mode stream' || true")


def env(ctx, with_rule=False):
    e = {"FS_TABLE_SUFFIX": ctx["params"]["suffix"]}
    if with_rule:
        e["QUALITY_AMT_MAX"] = str(ctx["params"]["amt_max"])
    return e


with DAG(
    dag_id="replay_kappa",
    description="Rejeu complet du journal Kafka vers des tables _v2 et comparaison v1/v2",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"suffix": Param("_v2", type="string", pattern=r"^_v[0-9]+$"),
            "amt_max": Param(5000, type="number", minimum=1)},
    tags=["fraudstream", "kappa"],
) as dag:
    t_stop = PythonOperator(task_id="arret_flux", python_callable=arret_flux)
    t_reset = PythonOperator(
        task_id="nouveau_checkpoint", python_callable=lambda **c: spark_submit(
            "kappa_replay.py", ["reset", "--suffix", c["params"]["suffix"]]))
    t_bronze = PythonOperator(
        task_id="rejeu_bronze_depuis_earliest", python_callable=lambda **c: spark_submit(
            "bronze.py", ["--trigger", "once"], env=env(c)))
    t_silver = PythonOperator(
        task_id="rejeu_silver_nouvelle_regle", python_callable=lambda **c: spark_submit(
            "silver.py", ["--trigger", "once"], env=env(c, with_rule=True)))
    t_gold = PythonOperator(
        task_id="rejeu_gold", python_callable=lambda **c: spark_submit("gold.py", env=env(c)))
    t_cmp = PythonOperator(
        task_id="comparaison_v1_v2", python_callable=lambda **c: spark_submit(
            "kappa_replay.py", ["compare", "--suffix", c["params"]["suffix"]]))

    t_stop >> t_reset >> t_bronze >> t_silver >> t_gold >> t_cmp
