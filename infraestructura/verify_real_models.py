"""Fresh-process recarga of real MLlib models persisted in HDFS."""
import json
from pathlib import Path
from datetime import datetime, timezone
from pyspark.ml import PipelineModel
from ml.riesgo_justin.spark import create_spark
from ml.riesgo_justin.storage import exists, read_json, join
from ml.riesgo_justin.storage import write_json
from pyspark.sql import functions as F

from infraestructura.runtime_config import current
runtime = current()
spark = create_spark()
try:
    root = "hdfs://namenode:9000/models/" + runtime["model_version"]
    path = join(root, "manifest.json")
    if not exists(spark, path):
        raise SystemExit(2)
    manifest = read_json(spark, path)
    if manifest.get("mock") is not False:
        raise ValueError("Real model manifest is not real")
    quality = json.loads(Path('/app/outputs/real/quality.json').read_text())
    if manifest.get('dataset_sha256') != runtime['dataset_sha256'] or manifest.get('model_version') != runtime['model_version']:
        raise ValueError('Models belong to a different dataset/code version')
    loaded = []
    for key, meta in manifest["selected"].items():
        if isinstance(meta, dict):
            model = PipelineModel.load(join(root, key))
            if not model.stages:
                raise ValueError(key)
            loaded.append(key)
    if not loaded:
        raise SystemExit("No disease/horizon has sufficient real training support")
    artifact = Path("/app/outputs/real")
    artifact.mkdir(parents=True, exist_ok=True)
    (artifact/"model-manifest.json").write_text(json.dumps(manifest, indent=2, ensure_ascii=False))
    verification = {"mode": "real", "models_loaded": loaded, "persistence_verified": True, "verified_at": datetime.now(timezone.utc).isoformat()}
    (artifact/"model-verification.json").write_text(json.dumps(verification, indent=2))
    coverage_uri = "hdfs://namenode:9000/processed/_metadata/cobertura-" + runtime["data_version"] + ".json"
    if not exists(spark, coverage_uri):
        observations = spark.read.parquet("hdfs://namenode:9000/processed/historico-semanal").cache()
        agg = [F.count("*").alias("rows"), *[F.count(c).alias(c) for c in ("casos_dengue", "casos_leptospirosis", "lluvia_mm", "temperatura_media_c", "humedad_media_pct", "agua_estancada_pct", "densidad_poblacional")]]
        coverage = {"source_commit": "a08ba63", "mock": False,
                    "province_year": [r.asDict() for r in observations.groupBy("provincia_id", "anio").agg(*agg).orderBy("provincia_id", "anio").collect()],
                    "epi_week": [r.asDict() for r in observations.groupBy("anio", "semana_epidemiologica").agg(*agg).orderBy("anio", "semana_epidemiologica").collect()]}
        write_json(spark, coverage_uri, coverage)
        (artifact/"coverage.json").write_text(json.dumps(coverage, indent=2))
    print(json.dumps(verification), flush=True)
finally:
    spark.stop()
