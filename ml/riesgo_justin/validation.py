"""Validaciones estructurales para snapshots Parquet de entrada."""
from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .schemas import HISTORICAL_SCHEMA


def read_historical(spark, path: str, windows_arrow_fallback: bool = True) -> DataFrame:
    """Lee Parquet con esquema explícito; Windows puede necesitar Arrow como adaptador."""
    try:
        return spark.read.schema(HISTORICAL_SCHEMA).parquet(path)
    except Exception as exc:
        # Hadoop nativo de Windows requiere hadoop.dll/winutils.exe. Solo adaptamos
        # ese error local conocido; el clúster Linux usa el lector Parquet de Spark.
        if not (windows_arrow_fallback and os.name == "nt" and "NativeIO$Windows.access0" in str(exc)):
            raise
        import pyarrow.dataset as ds

        table = ds.dataset(path, format="parquet", partitioning="hive").to_table()
        fields = HISTORICAL_SCHEMA.fieldNames()
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", suffix=".jsonl", delete=False) as tmp:
            temp_path = Path(tmp.name)
            for row in table.to_pylist():
                normalized = {name: row.get(name) for name in fields}
                tmp.write(json.dumps(normalized, default=str) + "\n")
        try:
            frame = spark.read.schema(HISTORICAL_SCHEMA).json(str(temp_path)).cache()
            frame.count()  # materializa el adaptador antes de borrar el JSON temporal
            return frame
        finally:
            temp_path.unlink(missing_ok=True)


def validate_historical(df: DataFrame, require_24: bool = False) -> list[str]:
    errors: list[str] = []
    expected = {field.name: field.dataType for field in HISTORICAL_SCHEMA.fields}
    actual = {field.name: field.dataType for field in df.schema.fields}
    for name, data_type in expected.items():
        if name not in actual:
            errors.append(f"falta columna obligatoria: {name}")
        elif actual[name] != data_type:
            errors.append(f"tipo incompatible para {name}: {actual[name]} != {data_type}")
    if errors:
        return errors

    bad = lambda condition: F.sum(F.when(condition, 1).otherwise(0))
    key_struct = F.struct("provincia_id", "anio", "semana_epidemiologica")
    metrics = df.agg(
        bad(F.col("provincia_id").isNull() | (F.length("provincia_id") != 2)).alias("bad_id"),
        bad(F.col("semana_epidemiologica").isNull() | ~F.col("semana_epidemiologica").between(1, 53)).alias("bad_week"),
        (F.count(F.lit(1)) - F.countDistinct(key_struct)).alias("duplicate_keys"),
        bad(F.col("casos_dengue") < 0).alias("bad_dengue"),
        bad(F.col("casos_leptospirosis") < 0).alias("bad_lepto"),
        bad(F.col("lluvia_mm") < 0).alias("bad_rain"),
        bad(F.col("densidad_poblacional") < 0).alias("bad_density"),
        bad(~F.col("humedad_media_pct").between(0, 100)).alias("bad_humidity"),
        bad(~F.col("agua_estancada_pct").between(0, 100)).alias("bad_water"),
        F.countDistinct("provincia_id").alias("province_count"),
    ).first().asDict()
    if metrics["bad_id"]:
        errors.append("provincia_id debe contener exactamente dos caracteres")
    if metrics["bad_week"]:
        errors.append("semana_epidemiologica debe estar entre 1 y 53")
    if metrics["duplicate_keys"]:
        errors.append("clave provincia/año/semana duplicada")
    for key, label in (("bad_dengue", "casos_dengue"), ("bad_lepto", "casos_leptospirosis"),
                       ("bad_rain", "lluvia_mm"), ("bad_density", "densidad_poblacional")):
        if metrics[key]:
            errors.append(f"{label} no puede ser negativo")
    for key, label in (("bad_humidity", "humedad_media_pct"), ("bad_water", "agua_estancada_pct")):
        if metrics[key]:
            errors.append(f"{label} debe estar entre 0 y 100")
    if require_24 and metrics["province_count"] != 24:
        errors.append("se esperaban 24 códigos provinciales")
    return errors
