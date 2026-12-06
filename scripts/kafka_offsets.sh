#!/usr/bin/env bash
# Affiche le nombre total de messages (somme des offsets de fin) par topic FraudStream.
export MSYS_NO_PATHCONV=1
docker exec -e KAFKA_HEAP_OPTS="-Xmx128m" fraudstream-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server kafka:9092 --topic-partitions 'transactions,cdc\..*,ref\.merchants,fraud\.alerts' 2>/dev/null \
| awk -F: '{s[$1]+=$3} END {for (t in s) printf "  %-22s %12d\n", t, s[t]}' | sort
