"""Esquemas públicos de la propuesta de integración v1."""
from pyspark.sql.types import (
    DateType, DoubleType, IntegerType, LongType, StringType, StructField,
    StructType, TimestampType,
)

HISTORICAL_SCHEMA = StructType([
    StructField("provincia_id", StringType(), False),
    StructField("provincia", StringType(), False),
    StructField("anio", IntegerType(), False),
    StructField("semana_epidemiologica", IntegerType(), False),
    StructField("fecha_inicio_semana", DateType(), False),
    StructField("fecha_fin_semana", DateType(), False),
    StructField("casos_dengue", IntegerType(), True),
    StructField("casos_leptospirosis", IntegerType(), True),
    StructField("lluvia_mm", DoubleType(), True),
    StructField("temperatura_media_c", DoubleType(), True),
    StructField("humedad_media_pct", DoubleType(), True),
    StructField("agua_estancada_pct", DoubleType(), True),
    StructField("densidad_poblacional", DoubleType(), True),
    StructField("fecha_corte", DateType(), False),
    StructField("casos_dengue_disponible_desde", TimestampType(), True),
    StructField("casos_leptospirosis_disponible_desde", TimestampType(), True),
    StructField("clima_disponible_desde", TimestampType(), True),
])

EVENT_KEY_FIELDS = [
    StructField("provincia_id", StringType(), False),
    StructField("provincia", StringType(), False),
    StructField("anio", IntegerType(), False),
    StructField("semana_epidemiologica", IntegerType(), False),
    StructField("fecha_inicio_semana", DateType(), False),
    StructField("fecha_fin_semana", DateType(), False),
    StructField("fecha_corte", DateType(), False),
]
EVENT_META_FIELDS = [
    StructField("schema_version", IntegerType(), False),
    StructField("event_id", StringType(), False),
    StructField("revision", IntegerType(), False),
]
CASES_EVENT_SCHEMA = StructType(EVENT_META_FIELDS + EVENT_KEY_FIELDS + [
    StructField("casos_dengue", IntegerType(), True),
    StructField("casos_leptospirosis", IntegerType(), True),
    StructField("casos_dengue_disponible_desde", TimestampType(), True),
    StructField("casos_leptospirosis_disponible_desde", TimestampType(), True),
])
CLIMATE_EVENT_SCHEMA = StructType(EVENT_META_FIELDS + EVENT_KEY_FIELDS + [
    StructField("lluvia_mm", DoubleType(), True),
    StructField("temperatura_media_c", DoubleType(), True),
    StructField("humedad_media_pct", DoubleType(), True),
    StructField("agua_estancada_pct", DoubleType(), True),
    StructField("densidad_poblacional", DoubleType(), True),
    StructField("clima_disponible_desde", TimestampType(), True),
])
ALERT_SCHEMA = StructType([
    StructField("schema_version", IntegerType(), False),
    StructField("alerta_id", StringType(), False),
    StructField("run_id", StringType(), False),
    StructField("revision_alerta", IntegerType(), False),
    StructField("provincia_id", StringType(), False),
    StructField("provincia", StringType(), False),
    StructField("anio", IntegerType(), False),
    StructField("semana_epidemiologica", IntegerType(), False),
    StructField("fecha_fin_semana", DateType(), False),
    StructField("enfermedad", StringType(), False),
    StructField("horizonte_semanas", IntegerType(), False),
    StructField("anio_objetivo", IntegerType(), False),
    StructField("semana_objetivo", IntegerType(), False),
    StructField("fecha_inicio_semana_objetivo", DateType(), False),
    StructField("probabilidad_brote", DoubleType(), True),
    StructField("nivel_riesgo", StringType(), True),
    StructField("estado", StringType(), False),
    StructField("modelo_version", StringType(), False),
    StructField("revision_casos", IntegerType(), False),
    StructField("revision_clima", IntegerType(), False),
    StructField("fecha_corte", DateType(), False),
    StructField("modo", StringType(), False),
    StructField("generado_en", TimestampType(), False),
])

PROVINCIAS = [
    ("01", "Azuay"), ("02", "Bolívar"), ("03", "Cañar"), ("04", "Carchi"),
    ("05", "Cotopaxi"), ("06", "Chimborazo"), ("07", "El Oro"), ("08", "Esmeraldas"),
    ("09", "Guayas"), ("10", "Imbabura"), ("11", "Loja"), ("12", "Los Ríos"),
    ("13", "Manabí"), ("14", "Morona Santiago"), ("15", "Napo"), ("16", "Pastaza"),
    ("17", "Pichincha"), ("18", "Tungurahua"), ("19", "Zamora Chinchipe"),
    ("20", "Galápagos"), ("21", "Sucumbíos"), ("22", "Orellana"),
    ("23", "Santo Domingo de los Tsáchilas"), ("24", "Santa Elena"),
]
