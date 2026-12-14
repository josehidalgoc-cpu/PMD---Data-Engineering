#!/usr/bin/env bash
set -euo pipefail

MODEL_ROOT=/app/models/mock-v2
VERIFY=/app/infraestructura/run_ml_load_models.py
TRAIN=/app/infraestructura/run_ml_training.py
HIST=/app/contratos/fixtures/historico-semanal
CAL=/app/contratos/fixtures/calendario-mock.json
IVY=/app/.ivy2

models_exist() {
  [[ -s "$MODEL_ROOT/manifest.json" ]] || return 1
  for disease in dengue leptospirosis; do
    for horizon in 2 3 4; do
      [[ -d "$MODEL_ROOT/$disease/h=$horizon/metadata" ]] || return 1
    done
  done
}

verify_models() {
  /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
    --conf "spark.jars.ivy=$IVY" \
    "$VERIFY" --models /app/models --version mock-v2
}

if [[ ! -f "$HIST/_SUCCESS" ]]; then
  /opt/spark/bin/spark-submit --master spark://spark-master:7077 /app/infraestructura/run_generate_fixtures.py
fi

if models_exist && verify_models; then
  echo "MODELS_READY source=reused verified=6"
  exit 0
fi

echo "MODELS_READY source=training reason=missing_or_failed_verification"
/opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  --conf "spark.jars.ivy=$IVY" \
  "$TRAIN" --historical "$HIST" --calendar "$CAL" \
  --output /app/models --mode retrospectivo --model-version mock-v2
verify_models
echo "MODELS_READY source=trained verified=6"
