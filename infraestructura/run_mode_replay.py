"""Replay bounded, chronological weeks of the selected dataset, preserving nulls."""
import json
import os
from pathlib import Path
from pyspark.sql import functions as F
from ml.riesgo_justin.spark import create_spark

mode = os.getenv("DATA_MODE", "mock")
from infraestructura.runtime_config import current
runtime = current() if mode == 'real' else {'model_version': 'mock-v1'}
marker = Path(f"/app/streaming/state/{runtime['model_version']}-replay.json")
existing_output = Path(f"/app/streaming/output/alertas-{mode}.jsonl")
if mode == "mock" and marker.exists() and existing_output.exists() and existing_output.stat().st_size:
    print("REPLAY_READY mode=mock source=existing-alerts", flush=True)
    raise SystemExit(0)
if marker.exists():
    print(f"REPLAY_READY mode={mode} source=reused", flush=True)
    raise SystemExit(0)
spark = create_spark()
spark.conf.set("spark.sql.jsonGenerator.ignoreNullFields", "false")
try:
    path = "/app/contratos/fixtures/historico-semanal" if mode == "mock" else "hdfs://namenode:9000" + runtime["historical_path"]
    source = spark.read.parquet(path)
    if mode == "mock":
        source = source.filter((F.col("anio") == 2025) & F.col("semana_epidemiologica").isin(1, 2) & (F.col("provincia_id") == "01"))
    else:
        # A bounded replay of the latest complete observed origins in the held-out period.
        weeks = source.filter(F.col("anio") >= 2025).groupBy("anio", "semana_epidemiologica").agg(F.count("casos_dengue").alias("n")).filter(F.col("n") >= 12).orderBy(F.desc("anio"), F.desc("semana_epidemiologica")).limit(2)
        source = source.join(weeks.select("anio", "semana_epidemiologica"), ["anio", "semana_epidemiologica"])
    rows = source.orderBy("anio", "semana_epidemiologica", "provincia_id").collect()
    if not rows:
        raise ValueError("No supported observed weeks for replay")
    # Reuse upstream event construction without installing a Kafka Python client.
    # jsonschema is used only by the validation helper; reuse preinstalled distribution via the extractor image in Compose.
    from productores.eventos import clave, evento_casos, evento_clima
    records = []
    for row in rows:
        record = row.asDict()
        for topic, make in (("casos-reportados", evento_casos), ("clima", evento_clima)):
            event = make(record)
            records.append((topic, clave(record["provincia_id"], record["anio"], record["semana_epidemiologica"]), json.dumps(event, ensure_ascii=False),
                            [("data_mode", mode.encode()), ('model_version', runtime['model_version'].encode())]))
    df = spark.createDataFrame(records, "topic string, key string, value string, headers array<struct<key:string,value:binary>>").coalesce(1)
    df.write.format("kafka").option("kafka.bootstrap.servers", "kafka:9092").save()
    info = {"mode": mode, "published_messages": len(records), "province_count": len({r.provincia_id for r in rows}), "weeks": sorted({(r.anio, r.semana_epidemiologica) for r in rows})}
    marker.parent.mkdir(parents=True, exist_ok=True)
    marker.write_text(json.dumps(info))
    print(json.dumps(info), flush=True)
finally:
    spark.stop()
