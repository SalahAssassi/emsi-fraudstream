#!/usr/bin/env bash
# Enregistre (ou met à jour) le connecteur Debezium PostgreSQL auprès de Kafka Connect.
# Usage : bash scripts/register_connector.sh   (depuis la racine du projet)
set -euo pipefail
CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
CONF="infra/debezium/postgres-connector.json"
NAME=$(python -c "import json;print(json.load(open('$CONF'))['name'])")

echo "Attente de Kafka Connect sur $CONNECT_URL ..."
for i in $(seq 1 60); do
  curl -sf "$CONNECT_URL/connectors" >/dev/null && break
  sleep 3
done

# PUT /connectors/<name>/config est idempotent : crée ou met à jour
python -c "import json;print(json.dumps(json.load(open('$CONF'))['config']))" \
  | curl -sf -X PUT -H "Content-Type: application/json" --data @- \
      "$CONNECT_URL/connectors/$NAME/config" >/dev/null
sleep 5
curl -s "$CONNECT_URL/connectors/$NAME/status"; echo
