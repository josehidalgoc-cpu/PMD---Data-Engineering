#!/usr/bin/env bash
set -euo pipefail
MODE="${DATA_MODE:-mock}"
[[ "$MODE" == mock || "$MODE" == real ]] || { echo "Invalid DATA_MODE: $MODE" >&2; exit 2; }
if [[ "$MODE" == real && "$1" != batch ]]; then
  VER=$(python3 /app/infraestructura/runtime_config.py)
  HIST=$(python3 -c 'from infraestructura.runtime_config import current; print("hdfs://namenode:9000" + current()["historical_path"])')
fi
SPARK=(/opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.sql.shuffle.partitions=4 --conf spark.sql.session.timeZone=UTC)
case "$1" in
  batch)
    exec "${SPARK[@]}" /app/infraestructura/run_real_batch.py
    ;;
  models)
    if [[ "$MODE" == mock ]]; then
      bash /app/infraestructura/ensure_models.sh
    elif "${SPARK[@]}" /app/infraestructura/verify_real_models.py; then
      echo "MODELS_READY mode=real source=reused"
    else
      "${SPARK[@]}" /app/infraestructura/run_ml_training.py --historical "$HIST" --calendar /app/outputs/real/calendar.json --output hdfs://namenode:9000/models --model-version "$VER" --data-mode real --mode retrospectivo
      "${SPARK[@]}" /app/infraestructura/verify_real_models.py
      echo "MODELS_READY mode=real source=trained"
    fi
    /opt/spark/bin/spark-submit --master 'local[1]' --conf spark.sql.shuffle.partitions=2 /app/dashboard/export_model_views.py --mode "$MODE"
    ;;
  streaming)
    if [[ "$MODE" == mock ]]; then
      HIST=/app/contratos/fixtures/historico-semanal; CAL=/app/contratos/fixtures/calendario-mock.json; MODELS=/app/models; VER=mock-v2
    else
      CAL=/app/outputs/real/calendar.json; MODELS=hdfs://namenode:9000/models
    fi
    exec "${SPARK[@]}" --conf spark.jars.ivy=/app/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /app/infraestructura/run_streaming.py --source kafka --historical "$HIST" --calendar "$CAL" --models "$MODELS" --model-version "$VER" --run-id "stream-$VER" --mode "$MODE" --state-db "/app/streaming/state/$VER.sqlite" --checkpoint "hdfs://namenode:9000/processed/_checkpoints/$VER" --output "/app/streaming/output/alertas-$MODE.jsonl" --ready-file "/app/streaming/state/$MODE-demo.ready"
    ;;
  replay)
    export SPARK_MASTER='local[1]'
    exec /opt/spark/bin/spark-submit --master 'local[1]' --conf spark.jars.ivy=/app/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /app/infraestructura/run_mode_replay.py
    ;;
esac
