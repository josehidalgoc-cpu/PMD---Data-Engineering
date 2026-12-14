"""Features temporales y etiquetas; todas las fechas se resuelven con tabla calendario."""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

DISEASES = {"dengue": "casos_dengue", "leptospirosis": "casos_leptospirosis"}
FEATURE_COLUMNS = [
    *[f"lluvia_t_menos_{lag}" for lag in range(1, 5)],
    "lluvia_suma_t_menos_1_a_4",
    *[f"casos_dengue_t_menos_{lag}" for lag in range(1, 5)],
    *[f"casos_leptospirosis_t_menos_{lag}" for lag in range(1, 5)],
    "temperatura_media_c_t", "humedad_media_pct_t", "agua_estancada_area_elegible_pct_t", "densidad_poblacional_t",
]


def calendar_with_index(calendar: DataFrame) -> DataFrame:
    """Añade índice continuo; rechaza semanas duplicadas o huecos de siete días."""
    required = {"anio", "semana_epidemiologica", "fecha_inicio_semana"}
    missing = required - set(calendar.columns)
    if missing:
        raise ValueError(f"Faltan campos del calendario: {sorted(missing)}")
    if calendar.groupBy("anio", "semana_epidemiologica").count().filter(F.col("count") != 1).limit(1).count():
        raise ValueError("Calendario con claves año/semana duplicadas")
    order = Window.orderBy("fecha_inicio_semana")
    ordered = calendar.select("anio", "semana_epidemiologica", "fecha_inicio_semana").withColumn(
        "_previous_date", F.lag("fecha_inicio_semana").over(order)
    )
    gap = ordered.filter(
        F.col("_previous_date").isNotNull() & (F.datediff("fecha_inicio_semana", "_previous_date") != 7)
    ).limit(1).count()
    if gap:
        raise ValueError("Calendario con hueco o intervalo distinto de siete días")
    return ordered.drop("_previous_date").withColumn("_calendar_idx", F.row_number().over(order) - 1).cache()


def build_features(observations: DataFrame, calendar: DataFrame, mode: str = "retrospectivo") -> DataFrame:
    """Features de origen t; `as_of` solo conserva rezagos con disponibilidad conocida a t."""
    if mode not in {"retrospectivo", "as_of"}:
        raise ValueError("mode debe ser retrospectivo o as_of")
    cal = calendar_with_index(calendar)
    base = observations.alias("o").join(
        cal.alias("c"), ["anio", "semana_epidemiologica"], "inner"
    ).select("o.*", F.col("c._calendar_idx"))
    base = base.withColumn(
        "_origin_cutoff_utc",
        F.to_timestamp(F.concat(F.date_format("fecha_fin_semana", "yyyy-MM-dd"), F.lit(" 23:59:59"))),
    )

    for lag in range(1, 5):
        prior = observations.alias("p").join(
            cal.alias("pc"), ["anio", "semana_epidemiologica"], "inner"
        ).select(
            F.col("p.provincia_id").alias("_pid"),
            (F.col("pc._calendar_idx") + F.lit(lag)).alias("_origin_idx"),
            F.col("p.lluvia_mm").alias(f"_rain_{lag}"),
            F.col("p.clima_disponible_desde").alias(f"_climate_available_{lag}"),
            F.col("p.casos_dengue").alias(f"_dengue_{lag}"),
            F.col("p.casos_dengue_disponible_desde").alias(f"_dengue_available_{lag}"),
            F.col("p.casos_leptospirosis").alias(f"_lepto_{lag}"),
            F.col("p.casos_leptospirosis_disponible_desde").alias(f"_lepto_available_{lag}"),
        )
        base = base.alias("b").join(
            prior.alias("p"),
            (F.col("b.provincia_id") == F.col("p._pid")) &
            (F.col("b._calendar_idx") == F.col("p._origin_idx")),
            "left",
        ).select("b.*", *[F.col(f"p.{name}") for name in prior.columns if name not in {"_pid", "_origin_idx"}])
        for disease, availability in (("dengue", f"_dengue_available_{lag}"),
                                      ("leptospirosis", f"_lepto_available_{lag}")):
            value = F.col(f"_{'dengue' if disease == 'dengue' else 'lepto'}_{lag}")
            if mode == "as_of":
                value = F.when(F.col(availability) <= F.col("_origin_cutoff_utc"), value)
            base = base.withColumn(f"casos_{disease}_t_menos_{lag}", value)
        rain_value = F.col(f"_rain_{lag}")
        if mode == "as_of":
            rain_value = F.when(F.col(f"_climate_available_{lag}") <= F.col("_origin_cutoff_utc"), rain_value)
        base = base.withColumn(f"lluvia_t_menos_{lag}", rain_value)

    all_rain = F.lit(True)
    rain_sum = F.lit(0.0)
    for lag in range(1, 5):
        rain = F.col(f"lluvia_t_menos_{lag}")
        all_rain = all_rain & rain.isNotNull()
        rain_sum = rain_sum + rain
    base = base.withColumn("lluvia_suma_t_menos_1_a_4", F.when(all_rain, rain_sum))

    climate_available = F.col("clima_disponible_desde") <= F.col("_origin_cutoff_utc")
    if mode == 'retrospectivo':
        # Explicit retrospective experiment: unknown publication time is not invented.
        # Known future publication times remain masked, including in this mode.
        climate_available = climate_available | F.col('clima_disponible_desde').isNull()
    for field in ("temperatura_media_c", "humedad_media_pct", "agua_estancada_pct", "densidad_poblacional"):
        feature = 'agua_estancada_area_elegible_pct_t' if field == 'agua_estancada_pct' else f'{field}_t'
        base = base.withColumn(feature, F.when(climate_available, F.col(field)))

    # No exponer casos contemporáneos ni variables internas en el vector del modelo.
    metadata = ["provincia_id", "provincia", "anio", "semana_epidemiologica", "fecha_inicio_semana", "fecha_fin_semana", "fecha_corte"]
    return base.withColumn("modo_disponibilidad", F.lit(mode)).select(
        *metadata, "_calendar_idx", "modo_disponibilidad", *FEATURE_COLUMNS
    )


def build_endemic_channels(indexed: DataFrame, disease: str) -> DataFrame:
    """Canal por provincia/año/semana: media + 2 SD muestral, con al menos dos años."""
    if disease not in DISEASES:
        raise ValueError(f"Enfermedad desconocida: {disease}")
    case_field = DISEASES[disease]
    targets = indexed.select(
        F.col("provincia_id").alias("_t_pid"), F.col("anio").alias("anio_objetivo"),
        F.col("semana_epidemiologica").alias("semana_objetivo"),
    ).distinct().alias("t")
    history = indexed.select(
        F.col("provincia_id").alias("_h_pid"), F.col("anio").alias("_h_year"),
        F.col("semana_epidemiologica").alias("_h_week"), F.col(case_field).alias("_h_cases"),
    ).alias("h")
    channels = targets.join(
        history,
        (F.col("t._t_pid") == F.col("h._h_pid")) &
        (F.col("t.semana_objetivo") == F.col("h._h_week")) &
        (F.col("h._h_year") < F.col("t.anio_objetivo")) &
        ((F.col("t.anio_objetivo") < 2025) | F.col("h._h_year").between(2020, 2024)),
        "left",
    ).groupBy("_t_pid", "anio_objetivo", "semana_objetivo").agg(
        F.countDistinct(F.when(F.col("_h_cases").isNotNull(), F.col("_h_year"))).alias("_years_observed"),
        F.avg("_h_cases").alias("_baseline_mean"),
        F.stddev_samp("_h_cases").alias("_baseline_sd"),
    ).withColumn(
        "canal_endemico",
        F.when(F.col("_years_observed") >= 2, F.col("_baseline_mean") + 2 * F.col("_baseline_sd")),
    )
    return channels


def _indexed_observations(observations: DataFrame, calendar: DataFrame) -> DataFrame:
    cal = calendar_with_index(calendar)
    return observations.alias("o").join(
        cal.alias("c"), ["anio", "semana_epidemiologica"], "inner"
    ).select(
        "o.provincia_id", "o.anio", "o.semana_epidemiologica", "o.fecha_inicio_semana",
        "o.casos_dengue", "o.casos_leptospirosis", F.col("c._calendar_idx").alias("_target_idx"),
        "o.casos_dengue_disponible_desde", "o.casos_leptospirosis_disponible_desde",
    )


def build_labels(features: DataFrame, observations: DataFrame, calendar: DataFrame) -> DataFrame:
    """Añade seis etiquetas; casos futuros solo aparecen en `y_*`, nunca en las features."""
    indexed = _indexed_observations(observations, calendar)
    out = features.alias("f")
    for disease, case_field in DISEASES.items():
        channels = build_endemic_channels(indexed, disease)
        for horizon in (2, 3, 4):
            target = indexed.select(
                F.col("provincia_id").alias("_t_pid"),
                (F.col("_target_idx") - F.lit(horizon)).alias("_origin_idx"),
                F.col("anio").alias("anio_objetivo"),
                F.col("semana_epidemiologica").alias("semana_objetivo"),
                F.col("fecha_inicio_semana").alias("fecha_inicio_semana_objetivo"),
                F.col(case_field).alias("_target_cases"),
                F.col(f"casos_{disease}_disponible_desde").alias("_target_available"),
            ).join(channels, ["_t_pid", "anio_objetivo", "semana_objetivo"], "left")
            joined = out.join(
                target.alias("t"),
                (F.col("f.provincia_id") == F.col("t._t_pid")) &
                (F.col("f._calendar_idx") == F.col("t._origin_idx")),
                "left",
            ).select(
                "f.*", F.col("t.anio_objetivo").alias(f"anio_objetivo_{disease}_h{horizon}"),
                F.col("t.semana_objetivo").alias(f"semana_objetivo_{disease}_h{horizon}"),
                F.col("t.fecha_inicio_semana_objetivo").alias(f"fecha_objetivo_{disease}_h{horizon}"),
                F.col("t._target_available").alias(f"disponible_desde_{disease}_h{horizon}"),
                F.when(
                    F.col("t.canal_endemico").isNotNull() & F.col("t._target_cases").isNotNull(),
                    (F.col("t._target_cases") > F.col("t.canal_endemico")).cast("int"),
                ).otherwise(F.lit(None).cast("int")).alias(f"y_{disease}_h{horizon}"),
            )
            out = joined.alias("f")
    return out.drop("_calendar_idx")


def build_training_frame(observations: DataFrame, calendar: DataFrame, mode: str = "retrospectivo") -> DataFrame:
    return build_labels(build_features(observations, calendar, mode=mode), observations, calendar)


