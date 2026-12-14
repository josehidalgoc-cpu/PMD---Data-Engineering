import unittest
from pathlib import Path

import pyarrow.dataset as ds
from pyspark.sql import functions as F

from ml.riesgo_justin.schemas import HISTORICAL_SCHEMA
from ml.riesgo_justin.spark import create_spark
from ml.riesgo_justin.validation import read_historical, validate_historical


FIXTURES = Path(__file__).resolve().parents[2] / "contratos" / "fixtures"


class FixtureContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = create_spark()
        cls.sample = cls.spark.range(1).select(
            F.lit("09").alias("provincia_id"), F.lit("Guayas").alias("provincia"),
            F.lit(2025).alias("anio"), F.lit(2).alias("semana_epidemiologica"),
            F.lit("2025-01-05").cast("date").alias("fecha_inicio_semana"),
            F.lit("2025-01-11").cast("date").alias("fecha_fin_semana"),
            F.lit(0).cast("int").alias("casos_dengue"), F.lit(None).cast("int").alias("casos_leptospirosis"),
            F.lit(None).cast("double").alias("lluvia_mm"), F.lit(28.4).alias("temperatura_media_c"),
            F.lit(84.2).alias("humedad_media_pct"), F.lit(5.1).alias("agua_estancada_pct"),
            F.lit(250.0).alias("densidad_poblacional"), F.lit("2026-11-30").cast("date").alias("fecha_corte"),
            F.lit(None).cast("timestamp").alias("casos_dengue_disponible_desde"),
            F.lit(None).cast("timestamp").alias("casos_leptospirosis_disponible_desde"),
            F.lit(None).cast("timestamp").alias("clima_disponible_desde"),
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_partitioned_parquet_and_null_vs_zero(self):
        dataset = ds.dataset(str(FIXTURES / "historico-semanal"), format="parquet", partitioning="hive")
        self.assertEqual(8640, dataset.count_rows())
        self.assertEqual("int32", str(dataset.schema.field("anio").type))
        self.assertEqual("int32", str(dataset.schema.field("semana_epidemiologica").type))
        table = dataset.to_table(columns=["provincia_id", "casos_dengue", "anio", "semana_epidemiologica"])
        self.assertEqual(24, len(set(table.column("provincia_id").to_pylist())))
        self.assertTrue(any(value == 0 for value in table.column("casos_dengue").to_pylist() if value is not None))
        self.assertTrue(any(value is None for value in table.column("casos_dengue").to_pylist()))
        self.assertTrue(any(value == 53 for value in table.column("semana_epidemiologica").to_pylist()))

    def test_spark_reads_partitioned_parquet(self):
        df = read_historical(self.spark, str(FIXTURES / "historico-semanal"))
        self.assertEqual(8640, df.count())
        self.assertEqual([], validate_historical(df, require_24=True))
        self.assertEqual("IntegerType()", str(df.schema["anio"].dataType))
    def test_in_memory_spark_validation(self):
        self.assertEqual([], validate_historical(self.sample))
        self.assertEqual(17, len(HISTORICAL_SCHEMA.fields))
        self.assertEqual("StringType()", str(HISTORICAL_SCHEMA["provincia_id"].dataType))

    def test_invalid_week_is_reported(self):
        invalid = self.sample.withColumn("semana_epidemiologica", F.lit(54))
        self.assertIn("semana_epidemiologica debe estar entre 1 y 53", validate_historical(invalid))

    def test_duplicate_key_is_reported(self):
        duplicate = self.sample.unionByName(self.sample)
        self.assertIn("clave provincia/año/semana duplicada", validate_historical(duplicate))


if __name__ == "__main__":
    unittest.main()


