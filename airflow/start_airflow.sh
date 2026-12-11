#!/usr/bin/env bash
# Démarrage d'Airflow : migration de la base, création de l'admin (si absent), puis
# scheduler + webserver + triggerer dans un seul processus (airflow standalone).
set -e
airflow db migrate
airflow users create --role Admin --username admin --password "${AIRFLOW_ADMIN_PASSWORD}" \
  --firstname Admin --lastname FraudStream --email admin@fraudstream.local || true
exec airflow standalone
