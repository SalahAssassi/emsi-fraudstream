"""DAG quotidien FraudStream :
contrôle des flux -> Bronze -> Silver (+ Great Expectations) -> porte qualité -> Gold
-> features -> entraînement des 3 modèles -> promotion si l'AUC-PR est meilleure -> scoring -> KPI.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from fraudstream_utils import controle_flux, spark_submit

default_args = {"owner": "fraudstream", "retries": 1, "retry_delay": timedelta(minutes=2)}

with DAG(
    dag_id="fraudstream_daily",
    description="Chaîne quotidienne : qualité, Gold, features, entraînement, promotion",
    start_date=datetime(2026, 12, 1),
    schedule="0 2 * * *",            # chaque nuit à 2 h
    catchup=False,
    max_active_runs=1,               # jamais deux chaînes en parallèle (RAM)
    default_args=default_args,
    tags=["fraudstream"],
) as dag:
    t_controle = PythonOperator(task_id="controle_flux", python_callable=controle_flux)
    t_bronze = PythonOperator(task_id="bronze", python_callable=spark_submit,
                              op_args=["bronze.py", ["--trigger", "once"]])
    t_silver = PythonOperator(task_id="silver_qualite_ge", python_callable=spark_submit,
                              op_args=["silver.py", ["--trigger", "once"]])
    t_gate = PythonOperator(task_id="porte_qualite", python_callable=spark_submit,
                            op_args=["quality_gate.py"])
    t_gold = PythonOperator(task_id="gold", python_callable=spark_submit, op_args=["gold.py"])
    t_feat = PythonOperator(task_id="features", python_callable=spark_submit, op_args=["features.py"])
    t_train = PythonOperator(task_id="entrainement", python_callable=spark_submit,
                             op_args=["train.py", ["--promote", "never"]],
                             op_kwargs={"driver_memory": "3g"}, retries=0)
    t_promo = PythonOperator(task_id="promotion_si_meilleur", python_callable=spark_submit,
                             op_args=["promote.py"])
    t_score = PythonOperator(task_id="scoring_nouvelles_tx", python_callable=spark_submit,
                             op_args=["score.py", ["--mode", "stream", "--trigger", "once"]])
    t_kpi = PythonOperator(task_id="gold_kpi_alertes", python_callable=spark_submit,
                           op_args=["gold.py"])

    t_controle >> t_bronze >> t_silver >> t_gate >> t_gold >> t_feat >> t_train >> t_promo >> t_score >> t_kpi
