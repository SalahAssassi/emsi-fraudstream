#!/usr/bin/env bash
# Crée les topics applicatifs de FraudStream (idempotent : --if-not-exists).
set -euo pipefail
export MSYS_NO_PATHCONV=1
KT() { docker exec -e KAFKA_HEAP_OPTS="-Xmx128m" fraudstream-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 "$@"; }

# transactions : source principale. Rétention infinie (retention.ms=-1) car en
# architecture Kappa le journal Kafka est la source de vérité rejouable.
KT --create --if-not-exists --topic transactions --partitions 3 --replication-factor 1 \
   --config retention.ms=-1
# ref.merchants : référentiel commerçants, topic "compacté" (on garde la dernière
# version de chaque clé = commerçant), comme une table.
KT --create --if-not-exists --topic ref.merchants --partitions 1 --replication-factor 1 \
   --config cleanup.policy=compact
# fraud.alerts : alertes produites par le job de scoring
KT --create --if-not-exists --topic fraud.alerts --partitions 3 --replication-factor 1

KT --describe --topic transactions
KT --describe --topic ref.merchants
KT --describe --topic fraud.alerts

# Topics CDC (créés automatiquement par Debezium avec la rétention par défaut de 7 jours) :
# rétention infinie pour que le rejeu Kappa puisse toujours reconstruire les référentiels.
for t in cdc.public.clients cdc.public.cartes; do
  if KT --list | grep -qx "$t"; then
    docker exec -e KAFKA_HEAP_OPTS="-Xmx128m" fraudstream-kafka-1 /opt/kafka/bin/kafka-configs.sh \
      --bootstrap-server kafka:9092 --alter --entity-type topics --entity-name "$t" \
      --add-config retention.ms=-1
  fi
done
