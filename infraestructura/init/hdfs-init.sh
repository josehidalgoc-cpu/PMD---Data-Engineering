#!/usr/bin/env bash
# Crea las zonas HDFS del proyecto (idempotente).
set -euo pipefail
FS="${HDFS_URI:-hdfs://namenode:9000}"
hdfs dfsadmin -fs "$FS" -safemode wait
hdfs dfs -fs "$FS" -mkdir -p /raw/msp/pdf/vectores /raw/msp/pdf/zoonoticas /raw/msp/tablas_extraidas /raw/chirps /raw/openmeteo \
         /raw/sentinel1 /raw/cartografia /raw/poblacion /processed/historico-semanal /processed/_metadata \
         /processed/_checkpoints /processed/alertas-riesgo /models
hdfs dfs -fs "$FS" -chmod -R 777 /raw /processed /models
echo "== Estructura HDFS =="
hdfs dfs -fs "$FS" -ls /
