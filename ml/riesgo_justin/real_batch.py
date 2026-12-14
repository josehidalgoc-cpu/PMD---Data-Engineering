"""Consolidate available real sources with upstream Spark batch functions."""
import json
import os
from datetime import date
from pathlib import Path

from pyspark.sql import functions as F
from procesamiento.batch import integrar_historico as upstream
from ingesta.comun.calendario_epi import generar_calendario
from .spark import create_spark
from .storage import exists, write_json
from infraestructura.runtime_config import versions


def main():
    if os.getenv("DATA_MODE", "mock") == "mock":
        import shutil
        if not Path("/app/contratos/fixtures/historico-semanal/_SUCCESS").exists():
            from .fixtures import generate
            generate(Path("/app/contratos/fixtures"))
        target = Path("/app/outputs/mock/historico-dashboard.parquet")
        target.parent.mkdir(parents=True, exist_ok=True)
        if not target.exists():
            shutil.copytree("/app/contratos/fixtures/historico-semanal", target)
        print("BATCH_READY mode=mock source=fixtures", flush=True)
        return
    spark = create_spark()
    base = os.getenv("HDFS_URI", "hdfs://namenode:9000")
    local = Path('/app/outputs/real')
    inventory = json.loads((local/'source-inventory.json').read_text())
    runtime = versions(inventory['dataset_sha256'])
    (local/'runtime.json').write_text(json.dumps(runtime, indent=2))
    historical = base + runtime['historical_path']
    marker = base + '/processed/_metadata/real-batch-' + runtime['data_version'] + '.json'
    try:
        if exists(spark, marker) and exists(spark, historical + "/_SUCCESS") and (local/'calendar.json').exists() and (local/'quality.json').exists():
            if not Path("/app/outputs/real/historico-dashboard.parquet").exists():
                spark.read.parquet(historical).coalesce(1).write.mode("overwrite").parquet("/app/outputs/real/historico-dashboard.parquet")
            print("BATCH_READY mode=real source=reused", flush=True)
            return
        ingestion = json.loads((local/'ingestion.json').read_text())
        series = upstream.leer_csv(spark, base + ingestion['curated_series'])
        rain_raw = upstream.leer_csv(spark, base + "/raw/chirps/lluvia_diaria_provincia.csv")
        # Bound the grid by actually published source coverage, not today's date.
        last_rain = rain_raw.agg(F.max("fecha")).first()[0]
        last_msp = series.filter(F.col("casos").cast("double").isNotNull()).select(
            F.col("anio").cast("int"), F.col("semana_epidemiologica").cast("int")).orderBy(F.desc("anio"), F.desc("semana_epidemiologica")).first()
        from ingesta.comun.calendario_epi import inicio_se1
        from datetime import timedelta
        msp_end = inicio_se1(last_msp.anio) + timedelta(weeks=last_msp.semana_epidemiologica-1, days=6)
        cutoff = max(date.fromisoformat(last_rain), msp_end)
        start = inicio_se1(2020)
        grid = upstream.cuadricula(spark, start, cutoff)
        cal = grid.select("anio", "semana_epidemiologica", "fecha_inicio_semana", "fecha_fin_semana").distinct()
        keys = ["provincia_id", "anio", "semana_epidemiologica"]
        cases = upstream.casos_semanales(series)
        rain = upstream.lluvia_semanal(rain_raw, cal)
        df = grid.join(cases, keys, "left").join(rain, keys, "left")
        missing = []
        om = base + "/raw/openmeteo/clima_diario_provincia.csv"
        if exists(spark, om):
            df = df.join(upstream.clima_semanal(upstream.leer_csv(spark, om), cal), keys, "left")
        else:
            missing.append("openmeteo")
            df = df.withColumn("temperatura_media_c", F.lit(None).cast("double")).withColumn("humedad_media_pct", F.lit(None).cast("double"))
        water = base + "/raw/sentinel1/agua_estancada_semanal.csv"
        if exists(spark, water):
            water_df = upstream.leer_csv(spark, water).select("provincia_id", F.col("anio").cast("int"), F.col("semana_epidemiologica").cast("int"),
                F.when((F.col('cobertura_valida_pct').cast('double') >= 60) & F.col('agua_estancada_pct').cast('double').between(0, 100),
                       F.col('agua_estancada_pct').cast('double')).alias('agua_estancada_pct'))
            df = df.join(water_df, keys, "left")
        else:
            missing.append("sentinel1")
            df = df.withColumn("agua_estancada_pct", F.lit(None).cast("double"))
        population = upstream.leer_csv(spark, base + "/raw/poblacion/poblacion_provincias.csv").select("provincia_id", F.col("densidad_poblacional").cast("double"))
        df = (df.join(population, "provincia_id", "left").withColumn("fecha_corte", F.lit(cutoff).cast("date"))
              .withColumn("clima_disponible_desde", F.lit(None).cast("timestamp")).select(*upstream.CAMPOS).cache())
        validation = upstream.validar(df)
        if not validation["ok"] or not validation["row_count"]:
            raise ValueError(validation)
        report = upstream.manifiesto(df, cutoff, validation, {
            "mock": False, "source_commit": "a08ba63", "missing_sources": missing,
            "complete_inputs": not missing, "as_of_operational": False,
            **runtime,
            "contract_exceptions": ['Sentinel-1: porcentaje sobre area observada elegible, no sobre area provincial total; variable experimental explicitamente denominada agua_estancada_area_elegible_pct_t'],
            "availability_policy": 'Null UTC availability retained; contemporaneous weekly climate/SAR only in retrospective experiments; as_of masks unknown or future availability.',
            "methods": {"cases": "MSP upstream extractors; calibrated vector charts and reconciled cumulative differences only",
                        "rain": "CHIRPS repository CSV; sum only complete 7-day epi weeks, spatial method gee_media_celdas_en_poligono",
                        "population": "repository INEC2022 transcription / provided area, constant reference density; publication time unknown",
                        "openmeteo": 'repository ERA5; one capital point per province; mean only with >=5 valid daily values; degrees C and relative humidity percent',
                        "sentinel1": 'repository SAR; VH+VV, VH<-16dB, VV<-15dB, change<=-3dB vs prior 365 days; slope<5deg, HAND<=15m, permanent-water mask; 250m; >=60pct valid coverage; denominator eligible observed area; JRC v1.4 permanent-water reference not historical as-of'},
        })
        measured = ('casos_dengue', 'casos_leptospirosis', 'lluvia_mm', 'temperatura_media_c', 'humedad_media_pct', 'agua_estancada_pct', 'densidad_poblacional')
        agg = [F.count('*').alias('rows'), *[F.count(c).alias(c) for c in measured]]
        report['coverage_by_year'] = [r.asDict() for r in df.groupBy('anio').agg(*agg).orderBy('anio').collect()]
        coverage = {'province_year': [r.asDict() for r in df.groupBy('provincia_id', 'anio').agg(*agg).orderBy('provincia_id', 'anio').collect()],
                    'epi_week': [r.asDict() for r in df.groupBy('anio', 'semana_epidemiologica').agg(*agg).orderBy('anio', 'semana_epidemiologica').collect()]}
        # Coalesce avoids hundreds of shuffle tasks while retaining contractual partitions.
        (df.coalesce(2).write.mode("overwrite").partitionBy("anio", "semana_epidemiologica").option("compression", "snappy").parquet(historical))
        # Archive the pre-integration active dataset before updating the contractual path.
        active = base + '/processed/historico-semanal'
        fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration())
        jpath = spark._jvm.org.apache.hadoop.fs.Path
        archive = base + '/processed/historico-semanal-versiones/legacy-before-official'
        if exists(spark, active + '/_SUCCESS') and not exists(spark, archive):
            if not fs.rename(jpath(active), jpath(archive)):
                raise RuntimeError('Could not archive prior historical dataset')
        df.coalesce(2).write.mode('overwrite').partitionBy('anio', 'semana_epidemiologica').option('compression', 'snappy').parquet(active)
        write_json(spark, base + "/processed/_metadata/historico-semanal.json", report)
        write_json(spark, base + "/processed/_metadata/validacion_historico.json", validation)
        write_json(spark, base + '/processed/_metadata/cobertura-' + runtime['data_version'] + '.json', coverage)
        (local/'coverage.json').write_text(json.dumps(coverage, indent=2))
        local = Path("/app/outputs/real")
        local.mkdir(parents=True, exist_ok=True)
        (local/"quality.json").write_text(json.dumps(report, default=str, indent=2))
        df.coalesce(1).write.mode("overwrite").parquet(str(local/"historico-dashboard.parquet"))
        weeks = generar_calendario(start, date(2027, 2, 1))
        (local/"calendar.json").write_text(json.dumps({
            "mock": False, "source_commit": "a08ba63", "provenance": "Upstream Sunday-Saturday calendar; SE1 contains Jan4; retrospective convention, not verified publication calendar",
            "weeks": [{"anio": w.anio, "semana_epidemiologica": w.semana, "fecha_inicio_semana": w.inicio.isoformat(), "fecha_fin_semana": w.fin.isoformat(), "calendario": "upstream-domingo-sabado"} for w in weeks]
        }))
        write_json(spark, marker, report)
        print(json.dumps({"BATCH_READY": True, **report}, default=str), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
