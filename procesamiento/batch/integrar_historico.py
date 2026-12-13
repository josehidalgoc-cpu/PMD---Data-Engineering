"""Spark batch: integra casos MSP + CHIRPS + Open-Meteo + Sentinel-1 + población en
`/processed/historico-semanal` (Parquet Snappy, partición anio/semana_epidemiologica)
y escribe el manifiesto `/processed/_metadata/historico-semanal.json` (contrato §3).

Reglas clave (contrato §3.3):
  * Cuadrícula completa 24 provincias x semanas epidemiológicas hasta la última semana COMPLETA <= fecha_corte.
  * 0 = cero confirmado; null = sin dato. Nunca se rellena con 0.
  * Lluvia semanal = suma de 7 días CHIRPS (si falta algún día -> null).
  * Temperatura/humedad semanal = media de días Open-Meteo (mínimo 5 de 7 días válidos, si no -> null).
  * Agua estancada: valor Sentinel-1 (ya null si cobertura insuficiente); fuera de [0,100] -> null.
  * Casos: no negativos; los inválidos pasan a null y se cuentan en el reporte.
  * `*_disponible_desde` sólo si se recuperó la fecha de publicación; si no, null.

Uso (ejemplo local):  spark-submit procesamiento/batch/integrar_historico.py --fecha-corte 2026-11-30
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import date

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from ingesta.comun.calendario_epi import generar_calendario, inicio_se1
from ingesta.comun.provincias import PROVINCIAS

SCHEMA_VERSION = 1
CAMPOS = ["provincia_id", "provincia", "anio", "semana_epidemiologica", "fecha_inicio_semana", "fecha_fin_semana",
          "casos_dengue", "casos_leptospirosis", "lluvia_mm", "temperatura_media_c", "humedad_media_pct",
          "agua_estancada_pct", "densidad_poblacional", "fecha_corte", "casos_dengue_disponible_desde",
          "casos_leptospirosis_disponible_desde", "clima_disponible_desde"]


def _limpio(c):
    """NaN/±inf -> null."""
    col = F.col(c) if isinstance(c, str) else c
    return F.when(F.isnan(col) | col.isin(float("inf"), float("-inf")), F.lit(None).cast("double")).otherwise(col.cast("double"))


def leer_csv(spark: SparkSession, ruta: str) -> DataFrame:
    return spark.read.option("header", True).option("inferSchema", False).csv(ruta)


def cuadricula(spark: SparkSession, fecha_inicio: date, fecha_corte: date) -> DataFrame:
    sem = generar_calendario(fecha_inicio, fecha_corte)
    cal = spark.createDataFrame([(s.anio, s.semana, s.inicio, s.fin) for s in sem],
                                "anio int, semana_epidemiologica int, fecha_inicio_semana date, fecha_fin_semana date")
    provs = spark.createDataFrame(sorted(PROVINCIAS.items()), "provincia_id string, provincia string")
    return provs.crossJoin(cal)


def casos_semanales(raw: DataFrame) -> DataFrame:
    c = (raw.select("enfermedad", "provincia_id", F.col("anio").cast("int").alias("anio"),
                    F.col("semana_epidemiologica").cast("int").alias("semana_epidemiologica"),
                    F.col("casos").cast("long").alias("casos"),
                    F.to_timestamp("disponible_desde").alias("disp"))
         .withColumn("casos", F.when(F.col("casos") >= 0, F.col("casos").cast("int"))))   # negativo -> null
    return (c.groupBy("provincia_id", "anio", "semana_epidemiologica")
             .agg(F.max(F.when(F.col("enfermedad") == "dengue", F.col("casos"))).alias("casos_dengue"),
                  F.max(F.when(F.col("enfermedad") == "leptospirosis", F.col("casos"))).alias("casos_leptospirosis"),
                  F.max(F.when(F.col("enfermedad") == "dengue", F.col("disp"))).alias("casos_dengue_disponible_desde"),
                  F.max(F.when(F.col("enfermedad") == "leptospirosis", F.col("disp"))).alias("casos_leptospirosis_disponible_desde")))


def lluvia_semanal(chirps: DataFrame, cal: DataFrame) -> DataFrame:
    d = chirps.select("provincia_id", F.to_date("fecha").alias("fecha"), F.col("lluvia_mm").cast("double").alias("ll"))
    j = d.join(cal, (d.fecha >= cal.fecha_inicio_semana) & (d.fecha <= cal.fecha_fin_semana))
    return (j.groupBy("provincia_id", "anio", "semana_epidemiologica")
             .agg(F.count("ll").alias("n"), F.sum("ll").alias("s"))
             .select("provincia_id", "anio", "semana_epidemiologica",
                     F.when((F.col("n") == 7) & (F.col("s") >= 0), F.col("s")).alias("lluvia_mm")))


def clima_semanal(om: DataFrame, cal: DataFrame, min_dias: int = 5) -> DataFrame:
    d = om.select("provincia_id", F.to_date("fecha").alias("fecha"),
                  F.col("temperatura_media_c").cast("double").alias("t"), F.col("humedad_media_pct").cast("double").alias("h"))
    j = d.join(cal, (d.fecha >= cal.fecha_inicio_semana) & (d.fecha <= cal.fecha_fin_semana))
    g = j.groupBy("provincia_id", "anio", "semana_epidemiologica").agg(
        F.count("t").alias("nt"), F.avg("t").alias("t"), F.count("h").alias("nh"), F.avg("h").alias("h"))
    return g.select("provincia_id", "anio", "semana_epidemiologica",
                    F.when(F.col("nt") >= min_dias, F.col("t")).alias("temperatura_media_c"),
                    F.when((F.col("nh") >= min_dias) & F.col("h").between(0, 100), F.col("h")).alias("humedad_media_pct"))


def integrar(spark: SparkSession, raw: str, fecha_corte: date, fecha_inicio: date) -> DataFrame:
    grid = cuadricula(spark, fecha_inicio, fecha_corte)
    cal = grid.select("anio", "semana_epidemiologica", "fecha_inicio_semana", "fecha_fin_semana").distinct()
    k = ["provincia_id", "anio", "semana_epidemiologica"]

    # casos = casos_semanales(leer_csv(spark, f"{raw}/msp/tablas_extraidas/casos_semanales.csv"))
    casos = casos_semanales(leer_csv(spark, f"{raw}/msp/serie_msp_provincia_semana.csv"))
    lluvia = lluvia_semanal(leer_csv(spark, f"{raw}/chirps/lluvia_diaria_provincia.csv"), cal)
    clima = clima_semanal(leer_csv(spark, f"{raw}/openmeteo/clima_diario_provincia.csv"), cal)
    agua = (leer_csv(spark, f"{raw}/sentinel1/agua_estancada_semanal.csv")
            .select("provincia_id", F.col("anio").cast("int").alias("anio"),
                    F.col("semana_epidemiologica").cast("int").alias("semana_epidemiologica"),
                    F.col("agua_estancada_pct").cast("double").alias("agua_estancada_pct")))
    pob = leer_csv(spark, f"{raw}/poblacion/poblacion_provincias.csv").select(
        "provincia_id", F.col("densidad_poblacional").cast("double").alias("densidad_poblacional"))

    df = (grid.join(casos, k, "left").join(lluvia, k, "left").join(clima, k, "left")
              .join(agua, k, "left").join(pob, "provincia_id", "left"))
    df = (df.withColumn("lluvia_mm", F.when(_limpio("lluvia_mm") >= 0, _limpio("lluvia_mm")))
            .withColumn("temperatura_media_c", _limpio("temperatura_media_c"))
            .withColumn("humedad_media_pct", F.when(_limpio("humedad_media_pct").between(0, 100), _limpio("humedad_media_pct")))
            .withColumn("agua_estancada_pct", F.when(_limpio("agua_estancada_pct").between(0, 100), _limpio("agua_estancada_pct")))
            .withColumn("densidad_poblacional", F.when(_limpio("densidad_poblacional") >= 0, _limpio("densidad_poblacional")))
            .withColumn("fecha_corte", F.lit(fecha_corte.isoformat()).cast("date"))
            .withColumn("clima_disponible_desde", F.lit(None).cast("timestamp")))   # no recuperable -> null (documentado)
    return df.select(*CAMPOS)


def validar(df: DataFrame) -> dict:
    """Reglas de calidad del contrato. Devuelve {check: valor}; 'ok' global al final."""
    n = df.count()
    dup = n - df.select("provincia_id", "anio", "semana_epidemiologica").distinct().count()
    por_sem = df.groupBy("anio", "semana_epidemiologica").agg(F.count("*").alias("n"))
    sem_incompletas = por_sem.filter(F.col("n") != len(PROVINCIAS)).count()
    malos = {
        "casos_negativos": df.filter((F.col("casos_dengue") < 0) | (F.col("casos_leptospirosis") < 0)).count(),
        "lluvia_negativa": df.filter(F.col("lluvia_mm") < 0).count(),
        "densidad_negativa": df.filter(F.col("densidad_poblacional") < 0).count(),
        "humedad_fuera_rango": df.filter(~F.col("humedad_media_pct").between(0, 100)).count(),
        "agua_fuera_rango": df.filter(~F.col("agua_estancada_pct").between(0, 100)).count(),
        "semana_fuera_1_53": df.filter(~F.col("semana_epidemiologica").between(1, 53)).count(),
        "fin_futuro": df.filter(F.col("fecha_fin_semana") > F.col("fecha_corte")).count(),
        "nan_o_inf": sum(df.filter(F.isnan(c) | F.col(c).isin(float("inf"), float("-inf"))).count()
                         for c in ("lluvia_mm", "temperatura_media_c", "humedad_media_pct", "agua_estancada_pct", "densidad_poblacional")),
    }
    rep = {"row_count": n, "duplicados": dup, "semanas_con_filas_distintas_de_24": sem_incompletas, **malos}
    rep["ok"] = dup == 0 and sem_incompletas == 0 and all(v == 0 for v in malos.values())
    return rep


def manifiesto(df: DataFrame, fecha_corte: date, validacion: dict, extra: dict) -> dict:
    nulos = df.agg(*[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in CAMPOS]).first().asDict()
    fm = df.agg(F.min("fecha_inicio_semana"), F.max("fecha_fin_semana")).first()
    camp_val = [c for c in CAMPOS if c in ("casos_dengue", "casos_leptospirosis", "lluvia_mm", "temperatura_media_c",
                                           "humedad_media_pct", "agua_estancada_pct", "densidad_poblacional")]
    falt_prov = {r["provincia_id"]: {c: int(r[c]) for c in camp_val}
                 for r in df.groupBy("provincia_id").agg(*[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in camp_val]).collect()}
    sin_casos = [f"{r['anio']}-{r['semana_epidemiologica']:02d}" for r in
                 df.groupBy("anio", "semana_epidemiologica")
                   .agg(F.count("casos_dengue").alias("a"), F.count("casos_leptospirosis").alias("b"))
                   .filter((F.col("a") == 0) & (F.col("b") == 0)).orderBy("anio", "semana_epidemiologica").collect()]
    return {"schema_version": SCHEMA_VERSION, "fecha_corte": fecha_corte.isoformat(),
            "fecha_inicio": fm[0].isoformat(), "fecha_fin": fm[1].isoformat(),
            "row_count": validacion["row_count"], "null_counts": {k: int(v) for k, v in nulos.items()},
            "faltantes_por_provincia": falt_prov, "semanas_sin_ningun_dato_de_casos": sin_casos,
            "validacion": validacion, **extra}


METODOS = {
    "casos": "Gacetas MSP (ETV y Eventos Zoonóticos): acumulados provinciales extraídos con pdfplumber; casos semanales = diferencia de acumulados de gacetas consecutivas; revisiones negativas y huecos -> null. Datos preliminares sujetos a revisión.",
    "lluvia_mm": "CHIRPS v2 diario 0,05° (ERDDAP NOAA): suma de 7 días; promedio espacial de celdas con centro dentro de la provincia.",
    "temperatura_humedad": "Open-Meteo Historical (ERA5): media de 24 h por día en America/Guayaquil; media semanal si >=5 de 7 días válidos; promedio de puntos de muestreo por provincia.",
    "agua_estancada_pct": "Sentinel-1 GRD IW VH (Google Earth Engine): mediana semanal sin imágenes posteriores al fin de semana, VH < umbral (dB), excluye agua permanente JRC >=90% y pendiente >5°; denominador = área observada válida; null si cobertura < 60%.",
    "densidad_poblacional": "Población Censo INEC 2022 / área geodésica WGS84 de provincias.geojson; constante en el tiempo (año de referencia 2022).",
    "calendario": "Calendario epidemiológico domingo-sábado, SE1 = semana que contiene el 4 de enero (verificado con ejemplo del contrato y gaceta SE45/2026 corte 14/11/2026).",
    "disponibilidad": "casos_*_disponible_desde = Last-Modified HTTP de la gaceta cuando se conoce; clima_disponible_desde = null (no recuperable). Una sola versión retrospectiva NO demuestra capacidad predictiva operativa.",
}


def escribir_texto(spark: SparkSession, uri: str, texto: str) -> None:
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(uri)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    out = fs.create(p, True)
    out.write(bytearray(texto.encode("utf-8")))
    out.close()


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--fecha-corte", required=True, help="AAAA-MM-DD, fecha de corte del snapshot de extracción")
    ap.add_argument("--fecha-inicio", default=inicio_se1(2020).isoformat())
    a = ap.parse_args(argv)
    base = os.getenv("HDFS_URI", "hdfs://namenode:9000").rstrip("/")
    raw = base + os.getenv("RAW_PATH", "/raw")
    hist = os.getenv("HISTORICAL_PATH", "/processed/historico-semanal")
    hist = hist if "://" in hist else base + hist
    meta = base + os.getenv("METADATA_PATH", "/processed/_metadata")
    spark = (SparkSession.builder.appName("integrar-historico-semanal")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic").getOrCreate())
    corte = date.fromisoformat(a.fecha_corte)
    df = integrar(spark, raw, corte, date.fromisoformat(a.fecha_inicio)).cache()
    val = validar(df)
    escribir_texto(spark, f"{meta}/validacion_historico.json", json.dumps(val, indent=2))
    if not val["ok"]:
        print("VALIDACIÓN FALLIDA:", json.dumps(val, indent=2), file=sys.stderr)
        return 2
    (df.repartition("anio", "semana_epidemiologica").write.mode("overwrite")
       .option("compression", "snappy").partitionBy("anio", "semana_epidemiologica").parquet(hist))
    escribir_texto(spark, f"{meta}/historico-semanal.json",
                   json.dumps(manifiesto(df, corte, val, {"fuentes_y_metodos": METODOS}), indent=2, ensure_ascii=False, default=str))
    print(f"OK: {val['row_count']} filas -> {hist}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
