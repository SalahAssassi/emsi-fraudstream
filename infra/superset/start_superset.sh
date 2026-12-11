#!/bin/bash
# Initialisation idempotente de Superset puis serveur web (1 worker : RAM)
set -e
superset db upgrade
superset fab create-admin --username admin --firstname Admin --lastname FraudStream \
  --email admin@fraudstream.local --password "$SUPERSET_ADMIN_PASSWORD" || true
superset init
exec gunicorn --bind 0.0.0.0:8088 --workers 1 --threads 4 --timeout 120 "superset.app:create_app()"
