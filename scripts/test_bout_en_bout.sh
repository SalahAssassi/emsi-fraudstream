#!/bin/bash
# Test de bout en bout FraudStream : une transaction frauduleuse ciblée doit traverser toute la chaîne
# (Kafka -> Bronze -> Silver -> scoring -> gold.fraud_alerts + topic fraud.alerts), puis contrôles
# de qualité, de gouvernance et d'accès. Affiche OK/ÉCHEC par étape ; code de sortie = nombre d'échecs.
# Prérequis : profils core + spark (+ mlops pour MLflow) démarrés, base bank et modèle en production.
# Usage : bash scripts/test_bout_en_bout.sh [client_id]
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1 PYTHONIOENCODING=utf-8
CLIENT=${1:-43}
ECHECS=0
etape() { echo; echo "=== $1"; }
ok()    { echo "    OK    $1"; }
ko()    { echo "    ÉCHEC $1"; ECHECS=$((ECHECS + 1)); }
SPARK() { docker exec fraudstream-spark-1 spark-submit --driver-memory 2g "$@" 2>&1 | grep -vE "WARN|SLF4J|warn|Protobuf|^\s*$|Downloading artifacts|INFO mlflow"; }
T0=$(date +%s)

etape "1. Services"
for c in kafka postgres connect minio spark mlflow; do
  docker ps --format '{{.Names}}' | grep -qx "fraudstream-$c-1" && ok "conteneur $c" || ko "conteneur $c arrêté"
done
st=$(curl -s -m 10 http://localhost:8083/connectors/pg-bank-cdc/status | grep -o '"state":"[A-Z]*"' | sort -u | tr '\n' ' ')
[[ "$st" == '"state":"RUNNING" ' ]] && ok "connecteur Debezium RUNNING" || ko "connecteur Debezium : $st"
curl -sf -m 10 http://localhost:5000/health >/dev/null && ok "MLflow" || ko "MLflow ne répond pas"

etape "2. Envoi d'une rafale frauduleuse (client $CLIENT)"
avant=$(docker exec -e KAFKA_HEAP_OPTS="-Xmx128m" fraudstream-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic fraud.alerts | awk -F: '{s+=$3} END {print s}')
out=$(./.venv/Scripts/python.exe src/sources/demo_fraude.py --client-id "$CLIENT" --scenario rafale)
echo "$out" | sed 's/^/    /'
TX=$(echo "$out" | awk '/^envoyé/ {print $3}' | tr '\n' ',' | sed 's/,$//')
[ -n "$TX" ] && ok "$(echo "$TX" | tr ',' '\n' | wc -l) transactions envoyées dans Kafka" || ko "envoi impossible"

etape "3. Bronze puis Silver (micro-batchs ponctuels)"
SPARK src/fraudspark/bronze.py --trigger once | grep "^\[bronze\] transactions" | sed 's/^/    /'
SPARK src/fraudspark/silver.py --trigger once | grep -E "^\[silver\] (transactions |batch)" | sed 's/^/    /'

etape "4. Scoring en flux (modèle en production)"
SPARK src/fraudspark/score.py --mode stream --trigger once | grep -E "^\[score\] (modèle|micro-batch)" | sed 's/^/    /'

etape "5. Vérifications (Delta + Kafka)"
cat > notebooks/_e2e_check.py <<EOF
import sys
from pyspark.sql import functions as F
from fraudspark.common import spark_session, path
spark = spark_session("e2e-check")
tx = "$TX".split(",")
s = spark.read.format("delta").load(path("silver", "transactions")).filter(F.col("trans_num").isin(tx))
a = spark.read.format("delta").load(path("gold", "fraud_alerts")).filter(F.col("trans_num").isin(tx))
print(f"silver={s.count()} alertes={a.count()} pii_absentes={not any(c in s.columns for c in ['first','last','street','dob','cc_num'])}")
a.select("cc_masked", "category", "amt", "score", "motifs").orderBy("score").show(truncate=False)
EOF
res=$(SPARK /opt/fraudstream/notebooks/_e2e_check.py); rm -f notebooks/_e2e_check.py
echo "$res" | sed 's/^/    /'
n=$(echo "$TX" | tr ',' '\n' | wc -l)
echo "$res" | grep -q "silver=$n " && ok "les $n transactions sont dans Silver" || ko "transactions absentes de Silver"
echo "$res" | grep -q "pii_absentes=True" && ok "aucune colonne nominative en Silver" || ko "colonne nominative en Silver"
na=$(echo "$res" | sed -n 's/.*alertes=\([0-9]*\).*/\1/p')
[ "${na:-0}" -ge 1 ] && ok "$na alerte(s) dans gold.fraud_alerts" || ko "aucune alerte dans Delta"
apres=$(docker exec -e KAFKA_HEAP_OPTS="-Xmx128m" fraudstream-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic fraud.alerts | awk -F: '{s+=$3} END {print s}')
[ $((apres - avant)) -eq "${na:-0}" ] && ok "$((apres - avant)) message(s) ajouté(s) au topic fraud.alerts ($avant -> $apres)" \
  || ko "topic fraud.alerts : +$((apres - avant)) messages pour $na alertes"

etape "6. Porte qualité"
q_out=$(SPARK src/fraudspark/quality_gate.py | grep "\[qualite\]")
echo "$q_out" | sed 's/^/    /'
echo "$q_out" | grep -q "\[qualite\] OK" && ok "porte qualité franchie" || ko "porte qualité"

etape "7. Gouvernance : catalogue vérifié contre les schémas Delta"
cat_out=$(SPARK src/fraudspark/build_catalogue.py | grep "\[catalogue\]")
echo "$cat_out" | sed 's/^/    /'
echo "$cat_out" | grep -q "\] OK" && ok "catalogue conforme" || ko "écarts dans le catalogue"

etape "8. Contrôle d'accès : analyste-bi ne peut pas lire Bronze"
acc=$(docker exec fraudstream-mlflow-1 python -c "
import boto3, botocore
s3 = boto3.client('s3', endpoint_url='http://minio:9000', aws_access_key_id='analyste-bi',
                  aws_secret_access_key='${MINIO_BI_PASSWORD:-analyste-bi-dev-pwd}')
try:
    s3.list_objects_v2(Bucket='lakehouse', Prefix='bronze/', MaxKeys=1); print('AUTORISE')
except botocore.exceptions.ClientError as e:
    print('REFUSE', e.response['Error']['Code'])" 2>&1 | tail -1)
echo "    $acc"
[[ "$acc" == REFUSE* ]] && ok "accès Bronze refusé à analyste-bi" || ko "accès Bronze non refusé"

echo
echo "=== Résultat : $ECHECS échec(s) en $(( $(date +%s) - T0 )) s"
exit $ECHECS
