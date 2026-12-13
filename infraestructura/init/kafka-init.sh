#!/usr/bin/env bash
# Crea los tópicos del enunciado (idempotente). Key = provincia_id|anio|SS.
set -euo pipefail
B="${BOOTSTRAP:-kafka:9092}"
K=/opt/kafka/bin/kafka-topics.sh
for t in "${TOPIC_CASES:-casos-reportados}" "${TOPIC_CLIMATE:-clima}" "${TOPIC_ALERTS:-alertas-riesgo}"; do
  $K --bootstrap-server "$B" --create --if-not-exists --topic "$t" --partitions 3 --replication-factor 1 \
     --config retention.ms=-1
done
echo "== Tópicos =="
$K --bootstrap-server "$B" --list
