"""Publica dos semanas del fixture Parquet en Kafka con Spark SQL.

Utilidad de smoke: no sustituye al productor Kafka del módulo de ingesta.
Todos los registros resultantes son mock.
"""
import argparse
import json

from pyspark.sql import functions as F

from ml.riesgo_justin.config import settings
from ml.riesgo_justin.spark import create_spark


parser = argparse.ArgumentParser()
parser.add_argument("--historical", required=True)
parser.add_argument("--year", type=int, default=2025)
parser.add_argument("--weeks", type=int, nargs="+", default=[1, 2])
parser.add_argument("--province-ids", nargs="*", help="subconjunto pequeño para smoke; predeterminado: todas")
parser.add_argument("--revision", type=int, default=1)
args = parser.parse_args()

spark = create_spark()
spark.conf.set("spark.sql.jsonGenerator.ignoreNullFields", "false")
source = spark.read.parquet(args.historical).filter(
    (F.col("anio") == args.year) & F.col("semana_epidemiologica").isin(args.weeks)
)
if args.province_ids:
    source = source.filter(F.col("provincia_id").isin(args.province_ids))
source = source.coalesce(1)
count = source.count()
if count == 0:
    raise RuntimeError("No hay semanas mock en el rango solicitado")

year = F.col("anio").cast("string")
week = F.lpad(F.col("semana_epidemiologica").cast("string"), 2, "0")
key = F.concat_ws("|", F.col("provincia_id"), year, week)
def publish(topic, payload_columns):
    event = F.struct(
        F.lit(1).alias("schema_version"),
        F.concat_ws("|", F.lit(topic), F.col("provincia_id"), year, week,
                    F.col("revision").cast("string")).alias("event_id"),
        F.col("revision"), F.col("provincia_id"), F.col("provincia"),
        F.col("anio"), F.col("semana_epidemiologica"),
        F.date_format("fecha_inicio_semana", "yyyy-MM-dd").alias("fecha_inicio_semana"),
        F.date_format("fecha_fin_semana", "yyyy-MM-dd").alias("fecha_fin_semana"),
        *payload_columns,
        F.date_format("fecha_corte", "yyyy-MM-dd").alias("fecha_corte"),
    )
    records = source.withColumn("revision", F.lit(args.revision)).select(
        key.alias("key"), F.to_json(event).alias("value")
    )
    (records.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)")
     .write.format("kafka")
     .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
     .option("topic", topic).save())


publish("casos-reportados", [
    F.col("casos_dengue"), F.col("casos_leptospirosis"),
    F.col("casos_dengue_disponible_desde"),
    F.col("casos_leptospirosis_disponible_desde"),
])
publish("clima", [
    F.col("lluvia_mm"), F.col("temperatura_media_c"), F.col("humedad_media_pct"),
    F.col("agua_estancada_pct"), F.col("densidad_poblacional"),
    F.col("clima_disponible_desde"),
])
print(json.dumps({"mock": True, "weeks": args.weeks, "rows_per_topic": count,
                  "province_ids": args.province_ids or "all",
                  "published_messages": count * 2, "broker": settings.kafka_bootstrap_servers}))
spark.stop()
