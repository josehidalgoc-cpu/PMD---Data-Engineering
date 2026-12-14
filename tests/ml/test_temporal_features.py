import unittest
import math
from datetime import date

from pyspark.sql import functions as F

from ml.riesgo_justin.features import (
    FEATURE_COLUMNS, build_endemic_channels, build_features, build_training_frame,
    calendar_with_index,
)
from ml.riesgo_justin.spark import create_spark


class TemporalFeatureTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = create_spark()
        weeks = cls.spark.range(263).withColumn("anio", (2020 + F.floor(F.col("id") / 52)).cast("int")) \
            .withColumn("semana_epidemiologica", (F.pmod("id", F.lit(52)) + 1).cast("int")) \
            .withColumn("fecha_inicio_semana", F.date_add(F.lit("2020-01-05").cast("date"), (F.col("id") * 7).cast("int")))
        provinces = cls.spark.range(2).select(
            F.when(F.col("id") == 0, F.lit("01")).otherwise(F.lit("09")).alias("provincia_id"),
            F.when(F.col("id") == 0, F.lit("Azuay")).otherwise(F.lit("Guayas")).alias("provincia"),
        )
        cls.observations = weeks.crossJoin(provinces).withColumn("fecha_fin_semana", F.date_add("fecha_inicio_semana", 6)) \
            .withColumn("fecha_corte", F.lit("2026-11-30").cast("date")) \
            .withColumn("casos_dengue", F.when((F.col("anio") < 2025) & (F.col("semana_epidemiologica") == 3), 2)
                        .when((F.col("anio") == 2025) & (F.col("semana_epidemiologica") == 3) & (F.col("provincia_id") == "01"), 2)
                        .when((F.col("anio") == 2025) & (F.col("semana_epidemiologica") == 3) & (F.col("provincia_id") == "09"), 3)
                        .when((F.col("anio") == 2025) & (F.col("semana_epidemiologica") == 1), 999).otherwise(0).cast("int")) \
            .withColumn("casos_leptospirosis", F.lit(0).cast("int")) \
            .withColumn("lluvia_mm", F.col("id").cast("double")) \
            .withColumn("temperatura_media_c", (F.lit(22.0) + F.pmod("id", F.lit(3))).cast("double")) \
            .withColumn("humedad_media_pct", F.lit(80.0)) \
            .withColumn("agua_estancada_pct", F.lit(4.0)) \
            .withColumn("densidad_poblacional", F.lit(100.0)) \
            .withColumn("casos_dengue_disponible_desde", F.lit(None).cast("timestamp")) \
            .withColumn("casos_leptospirosis_disponible_desde", F.lit(None).cast("timestamp")) \
            .withColumn("clima_disponible_desde", F.lit(None).cast("timestamp"))
        cls.calendar = cls.observations.select("anio", "semana_epidemiologica", "fecha_inicio_semana").distinct()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_lags_follow_calendar_across_year_and_missing_sums_stay_null(self):
        frame = build_features(self.observations, self.calendar)
        row = frame.filter((F.col("provincia_id") == "09") & (F.col("anio") == 2025) & (F.col("semana_epidemiologica") == 1)).first()
        self.assertEqual(259.0, row["lluvia_t_menos_1"])
        self.assertEqual(256.0, row["lluvia_t_menos_4"])
        self.assertEqual(1030.0, row["lluvia_suma_t_menos_1_a_4"])
        self.assertNotIn("casos_dengue", frame.columns)
        self.assertNotIn("casos_dengue_t", frame.columns)
        missing_week = self.observations.filter(F.col("id") != 259)
        missing_row = build_features(missing_week, self.calendar).filter((F.col("provincia_id") == "09") & (F.col("anio") == 2025) & (F.col("semana_epidemiologica") == 1)).first()
        self.assertIsNone(missing_row["lluvia_t_menos_1"])
        self.assertEqual(258.0, missing_row["lluvia_t_menos_2"])
        self.assertIsNone(missing_row["lluvia_suma_t_menos_1_a_4"])

    def test_future_changes_do_not_change_origin_features(self):
        changed = self.observations.withColumn(
            "lluvia_mm", F.when(F.col("id") > 260, F.lit(999999.0)).otherwise(F.col("lluvia_mm"))
        ).withColumn("casos_dengue", F.when(F.col("id") > 260, F.lit(999)).otherwise(F.col("casos_dengue")))
        a = build_features(self.observations, self.calendar).filter((F.col("provincia_id") == "09") & (F.col("anio") == 2025) & (F.col("semana_epidemiologica") == 1)).select(*FEATURE_COLUMNS).first()
        b = build_features(changed, self.calendar).filter((F.col("provincia_id") == "09") & (F.col("anio") == 2025) & (F.col("semana_epidemiologica") == 1)).select(*FEATURE_COLUMNS).first()
        self.assertEqual(a, b)

    def test_as_of_hides_values_without_known_availability(self):
        row = build_features(self.observations, self.calendar, mode="as_of").filter(
            (F.col("provincia_id") == "09") & (F.col("anio") == 2025) & (F.col("semana_epidemiologica") == 1)
        ).first()
        self.assertIsNone(row["lluvia_t_menos_1"])
        self.assertIsNone(row["casos_dengue_t_menos_1"])
        self.assertIsNone(row["temperatura_media_c_t"])

    def test_label_equality_is_zero_superior_is_one_and_channel_freezes(self):
        trained = build_training_frame(self.observations, self.calendar)
        targets = {r["provincia_id"]: r["y_dengue_h2"] for r in trained.filter(
            (F.col("anio") == 2025) & (F.col("semana_epidemiologica") == 1)
        ).select("provincia_id", "y_dengue_h2").collect()}
        self.assertEqual(0, targets["01"])
        self.assertEqual(1, targets["09"])
        last_origin = trained.filter((F.col("anio") == 2025) & (F.col("semana_epidemiologica") == 3)).select("y_dengue_h2").first()
        self.assertIsNone(last_origin["y_dengue_h2"])

        indexed = self.observations.join(calendar_with_index(self.calendar), ["anio", "semana_epidemiologica", "fecha_inicio_semana"]).select(
            "provincia_id", "anio", "semana_epidemiologica", "casos_dengue", F.col("_calendar_idx").alias("_target_idx")
        )
        before = build_endemic_channels(indexed, "dengue").filter((F.col("anio_objetivo") == 2025) & (F.col("semana_objetivo") == 3)).select("_t_pid", "canal_endemico")
        changed = indexed.withColumn("casos_dengue", F.when(F.col("anio") >= 2025, 900).otherwise(F.col("casos_dengue")))
        after = build_endemic_channels(changed, "dengue").filter((F.col("anio_objetivo") == 2025) & (F.col("semana_objetivo") == 3)).select("_t_pid", "canal_endemico")
        self.assertEqual(sorted(before.collect()), sorted(after.collect()))
        self.assertEqual(2.0, before.filter(F.col("_t_pid") == "01").first()["canal_endemico"])

    def test_week_53_is_a_real_calendar_predecessor(self):
        weeks = self.spark.range(3).withColumn("anio", F.when(F.col("id") < 2, 2023).otherwise(2024).cast("int")) \
            .withColumn("semana_epidemiologica", F.when(F.col("id") == 0, 52).when(F.col("id") == 1, 53).otherwise(1).cast("int")) \
            .withColumn("fecha_inicio_semana", F.when(F.col("id") == 0, F.lit("2023-12-24")).when(F.col("id") == 1, F.lit("2023-12-31")).otherwise(F.lit("2024-01-07")).cast("date"))
        obs = weeks.withColumn("provincia_id", F.lit("09")).withColumn("provincia", F.lit("Guayas")) \
            .withColumn("fecha_fin_semana", F.date_add("fecha_inicio_semana", 6)) \
            .withColumn("fecha_corte", F.lit("2026-11-30").cast("date")) \
            .withColumn("casos_dengue", F.col("id").cast("int")) \
            .withColumn("casos_leptospirosis", F.lit(None).cast("int")) \
            .withColumn("lluvia_mm", F.col("id").cast("double")) \
            .withColumn("temperatura_media_c", F.lit(20.0)) \
            .withColumn("humedad_media_pct", F.lit(80.0)) \
            .withColumn("agua_estancada_pct", F.lit(2.0)) \
            .withColumn("densidad_poblacional", F.lit(10.0)) \
            .withColumn("casos_dengue_disponible_desde", F.lit(None).cast("timestamp")) \
            .withColumn("casos_leptospirosis_disponible_desde", F.lit(None).cast("timestamp")) \
            .withColumn("clima_disponible_desde", F.lit(None).cast("timestamp"))
        cal = obs.select("anio", "semana_epidemiologica", "fecha_inicio_semana")
        row = build_features(obs, cal).filter((F.col("anio") == 2024) & (F.col("semana_epidemiologica") == 1)).first()
        self.assertEqual(1.0, row["lluvia_t_menos_1"])
        self.assertEqual(0.0, row["lluvia_t_menos_2"])

    def test_sample_standard_deviation_and_insufficient_history(self):
        changed = self.observations.withColumn(
            "casos_dengue",
            F.when((F.col("semana_epidemiologica") == 3) & (F.col("anio") == 2020), 2)
             .when((F.col("semana_epidemiologica") == 3) & (F.col("anio") == 2021), 4)
             .when((F.col("semana_epidemiologica") == 3) & (F.col("anio") == 2022), 6)
             .otherwise(F.col("casos_dengue")),
        )
        cal = calendar_with_index(self.calendar)
        indexed = changed.join(cal, ["anio", "semana_epidemiologica", "fecha_inicio_semana"]).select(
            "provincia_id", "anio", "semana_epidemiologica", "casos_dengue", F.col("_calendar_idx").alias("_target_idx")
        )
        channel = build_endemic_channels(indexed, "dengue").filter(
            (F.col("_t_pid") == "01") & (F.col("anio_objetivo") == 2022) & (F.col("semana_objetivo") == 3)
        ).first()["canal_endemico"]
        self.assertTrue(math.isclose(channel, 3 + 2 * math.sqrt(2), rel_tol=1e-6))
        too_little = build_endemic_channels(indexed.filter(F.col("anio") <= 2021), "dengue").filter(
            (F.col("_t_pid") == "01") & (F.col("anio_objetivo") == 2021) & (F.col("semana_objetivo") == 3)
        ).first()
        self.assertIsNone(too_little["canal_endemico"])

    def test_missing_target_case_stays_null(self):
        features = build_features(self.observations, self.calendar)
        missing_target = self.observations.withColumn(
            "casos_dengue", F.when((F.col("anio") == 2025) & (F.col("semana_epidemiologica") == 3), F.lit(None).cast("int")).otherwise(F.col("casos_dengue"))
        )
        labels = build_training_frame(missing_target, self.calendar).filter(
            (F.col("anio") == 2025) & (F.col("semana_epidemiologica") == 1)
        ).select("y_dengue_h2").first()
        self.assertIsNone(labels["y_dengue_h2"])

    def test_label_availability_is_distinct_from_feature_availability(self):
        with_availability = self.observations.withColumn(
            "casos_dengue_disponible_desde",
            F.when((F.col("anio") == 2025) & (F.col("semana_epidemiologica") == 3),
                   F.lit("2025-01-25 12:00:00").cast("timestamp")),
        )
        row = build_training_frame(with_availability, self.calendar).filter(
            (F.col("provincia_id") == "09") & (F.col("anio") == 2025) & (F.col("semana_epidemiologica") == 1)
        ).select("disponible_desde_dengue_h2").first()
        self.assertIsNotNone(row["disponible_desde_dengue_h2"])

    def test_calendar_gap_is_rejected(self):
        broken = self.calendar.filter(~((F.col("anio") == 2021) & (F.col("semana_epidemiologica") == 49)))
        with self.assertRaisesRegex(ValueError, "hueco"):
            calendar_with_index(broken)

    def test_retrospective_climate_is_explicit_and_known_future_is_hidden(self):
        row = build_features(self.observations, self.calendar).first()
        self.assertIsNotNone(row['temperatura_media_c_t'])
        self.assertEqual(4.0, row['agua_estancada_area_elegible_pct_t'])
        future = self.observations.withColumn('clima_disponible_desde', F.lit('2099-01-01').cast('timestamp'))
        self.assertIsNone(build_features(future, self.calendar).first()['temperatura_media_c_t'])

    def test_training_labels_are_purged_before_validation_origin(self):
        from ml.riesgo_justin.training import purge_boundary
        frame = self.spark.createDataFrame([
            (2023, date(2023, 12, 20), date(2023, 12, 6)),
            (2023, date(2023, 12, 1), date(2023, 11, 17)),
            (2024, date(2024, 1, 1), date(2023, 12, 18)),
        ], 'anio_objetivo_dengue_h2 int, fecha_objetivo_dengue_h2 date, fecha_inicio_semana date')
        train = frame.filter('anio_objetivo_dengue_h2 = 2023')
        out = purge_boundary(frame, train, 'dengue', 2, 2024).collect()
        self.assertEqual(1, len(out))
        self.assertEqual(date(2023, 12, 1), out[0].fecha_objetivo_dengue_h2)


if __name__ == "__main__":
    unittest.main()




