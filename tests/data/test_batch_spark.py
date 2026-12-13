"""Integración batch sobre datos SINTÉTICOS: verifica el contrato del Parquet y las reglas de calidad."""
import json
from datetime import date
from pathlib import Path

import pandas as pd
import pytest
from pyspark.sql import functions as F

from ingesta.comun.provincias import IDS
from procesamiento.batch import integrar_historico as ih
from tests.data.make_synthetic import crear_raw


@pytest.fixture(scope="module")
def entorno(tmp_path_factory, spark):
    raiz = tmp_path_factory.mktemp("hdfs")
    info = crear_raw(raiz, date(2024, 12, 1), date(2025, 3, 15))
    mp = pytest.MonkeyPatch()
    mp.setenv("HDFS_URI", f"file://{raiz}")
    rc = ih.main(["--fecha-corte", "2025-03-15", "--fecha-inicio", "2024-12-01"])
    mp.undo()
    return raiz, info, rc


def leer(spark, raiz):
    return spark.read.parquet(f"file://{raiz}/processed/historico-semanal")


def test_ejecuta_y_cuadricula_completa(entorno, spark):
    raiz, info, rc = entorno
    assert rc == 0
    df = leer(spark, raiz)
    assert df.count() == 24 * info["n_semanas"]
    assert df.select("provincia_id", "anio", "semana_epidemiologica").distinct().count() == df.count()
    assert df.groupBy("anio", "semana_epidemiologica").count().filter("count != 24").count() == 0
    assert set(r[0] for r in df.select("provincia_id").distinct().collect()) == set(IDS)


def test_particiones_y_compresion(entorno):
    raiz, *_ = entorno
    assert (raiz / "processed/historico-semanal/anio=2025/semana_epidemiologica=2").is_dir()
    assert (raiz / "processed/historico-semanal/anio=2024/semana_epidemiologica=52").is_dir()
    partes = list((raiz / "processed/historico-semanal").rglob("*.parquet"))
    assert partes and all(".snappy" in p.name for p in partes)


def test_esquema_del_contrato(entorno, spark):
    raiz, *_ = entorno
    t = {f.name: f.dataType.simpleString() for f in leer(spark, raiz).schema.fields}
    esperado = {"provincia_id": "string", "provincia": "string", "anio": "int", "semana_epidemiologica": "int",
                "fecha_inicio_semana": "date", "fecha_fin_semana": "date", "casos_dengue": "int", "casos_leptospirosis": "int",
                "lluvia_mm": "double", "temperatura_media_c": "double", "humedad_media_pct": "double",
                "agua_estancada_pct": "double", "densidad_poblacional": "double", "fecha_corte": "date",
                "casos_dengue_disponible_desde": "timestamp", "casos_leptospirosis_disponible_desde": "timestamp",
                "clima_disponible_desde": "timestamp"}
    assert {k: t[k] for k in esperado} == esperado and set(t) == set(esperado)


def test_cero_vs_nulo_en_casos(entorno, spark):
    raiz, info, _ = entorno
    df = leer(spark, raiz).toPandas().set_index(["provincia_id", "anio", "semana_epidemiologica"])
    raw = pd.read_csv(raiz / "raw/msp/tablas_extraidas/casos_semanales.csv", dtype={"provincia_id": str})
    huecos = raw[raw["casos"].isna() & (raw["enfermedad"] == "dengue")]
    assert len(huecos) > 0
    for _, r in huecos.iterrows():
        assert pd.isna(df.loc[(r.provincia_id, int(r.anio), int(r.semana_epidemiologica)), "casos_dengue"])   # null, no 0
    pid, anio, se, enf = info["caso_negativo"]
    col = "casos_dengue" if enf == "dengue" else "casos_leptospirosis"
    assert pd.isna(df.loc[(pid, anio, se), col])                       # negativo -> null
    assert (df["casos_dengue"].dropna() >= 0).all()


def test_lluvia_suma_7_dias_y_huecos(entorno, spark):
    raiz, info, _ = entorno
    df = leer(spark, raiz).toPandas().set_index(["provincia_id", "anio", "semana_epidemiologica"])
    ch = pd.read_csv(raiz / "raw/chirps/lluvia_diaria_provincia.csv", dtype={"provincia_id": str}, parse_dates=["fecha"])
    fila = df.loc[("09", 2025, 2)]
    esperado = ch[(ch.provincia_id == "09") & (ch.fecha >= "2025-01-05") & (ch.fecha <= "2025-01-11")]["lluvia_mm"].sum()
    assert fila["lluvia_mm"] == pytest.approx(esperado)
    assert pd.isna(df.loc[info["huecos"]["lluvia_null"], "lluvia_mm"])          # falta 1 día -> null, no suma parcial
    assert pd.isna(df.loc[info["huecos"]["clima_null"], "temperatura_media_c"])  # 3 de 7 días sin dato (<5 válidos)


def test_agua_nula_no_se_rellena_y_rangos(entorno, spark):
    raiz, *_ = entorno
    df = leer(spark, raiz).toPandas()
    assert df["agua_estancada_pct"].isna().any()
    assert df["agua_estancada_pct"].dropna().between(0, 100).all()
    assert df["humedad_media_pct"].dropna().between(0, 100).all()
    assert df["densidad_poblacional"].notna().all() and (df["densidad_poblacional"] >= 0).all()


def test_sin_semanas_futuras_ni_disponibilidad_inventada(entorno, spark):
    raiz, *_ = entorno
    df = leer(spark, raiz).toPandas()
    assert (pd.to_datetime(df["fecha_fin_semana"]) <= pd.Timestamp("2025-03-15")).all()
    assert df["clima_disponible_desde"].isna().all() and df["casos_dengue_disponible_desde"].isna().all()
    assert (df["fecha_corte"].astype(str) == "2025-03-15").all()


def test_manifiesto(entorno, spark):
    raiz, info, _ = entorno
    m = json.loads((raiz / "processed/_metadata/historico-semanal.json").read_text())
    assert m["schema_version"] == 1 and m["fecha_corte"] == "2025-03-15"
    assert m["row_count"] == 24 * info["n_semanas"]
    assert set(m["null_counts"]) >= {"casos_dengue", "lluvia_mm", "agua_estancada_pct"}
    assert "fuentes_y_metodos" in m and "faltantes_por_provincia" in m and len(m["faltantes_por_provincia"]) == 24
    assert m["validacion"]["ok"] is True
    assert (raiz / "processed/_metadata/validacion_historico.json").exists()


def test_validar_detecta_duplicados_y_rangos(entorno, spark):
    raiz, *_ = entorno
    df = leer(spark, raiz)
    malo = (df.unionByName(df.limit(1))
              .withColumn("humedad_media_pct", F.when(F.col("provincia_id") == "09", F.lit(150.0)).otherwise(F.col("humedad_media_pct"))))
    rep = ih.validar(malo)
    assert rep["ok"] is False and rep["duplicados"] == 1 and rep["humedad_fuera_rango"] > 0
