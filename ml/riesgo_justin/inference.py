"""Predicción batch reutilizable por streaming y compatible con ALERT_SCHEMA."""
from __future__ import annotations

import argparse
import json
import uuid
from datetime import datetime, timezone
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from .features import DISEASES, FEATURE_COLUMNS, build_features, calendar_with_index
from .schemas import ALERT_SCHEMA
from .spark import create_spark
from .training import FIXTURES, read_calendar
from .validation import read_historical
from .storage import join as uri_join, exists, read_json

_MODEL_CACHE = {}


def risk_level(score: float | None, low: float = 0.30, high: float = 0.70) -> str | None:
    if score is None:
        return None
    return "bajo" if score < low else ("medio" if score < high else "alto")


def infer_alerts(observations, calendar, models_root: str, model_version: str,
                 origin_year: int, origin_week: int, run_id: str, mode: str = "retrospectivo",
                 province_ids: set[str] | None = None,
                 revisions: dict[str, tuple[int, int]] | None = None) -> list[dict]:
    spark = observations.sparkSession
    root = uri_join(models_root, model_version)
    manifest_path = uri_join(root, "manifest.json")
    manifest = read_json(spark, manifest_path) if exists(spark, manifest_path) else {}
    if manifest and bool(manifest.get("mock")) != (mode == "mock"):
        raise ValueError("El modo de inferencia no coincide con la procedencia del modelo")
    if manifest.get("feature_columns") != FEATURE_COLUMNS:
        manifest = {}

    origin = calendar.filter((F.col("anio") == origin_year) & (F.col("semana_epidemiologica") == origin_week)).first()
    if origin is None:
        raise ValueError("La semana de origen no existe en el calendario configurado")
    cal_idx = calendar_with_index(calendar)
    origin_idx = cal_idx.filter((F.col("anio") == origin_year) & (F.col("semana_epidemiologica") == origin_week)).first()["_calendar_idx"]
    calendar_by_idx = {int(r["_calendar_idx"]): r.asDict(recursive=True) for r in cal_idx.collect()}
    # Una alerta por enfermedad/horizonte; objetivo resuelto sobre el calendario, nunca sobre casos futuros.
    indexed_observations = observations.join(cal_idx.select("anio", "semana_epidemiologica", "_calendar_idx"), ["anio", "semana_epidemiologica"], "inner")
    scoped = indexed_observations.filter(F.col("_calendar_idx") <= origin_idx).drop("_calendar_idx")
    feature_mode = "as_of" if mode == "as_of" else "retrospectivo"
    features = build_features(scoped, calendar.filter(F.col("fecha_inicio_semana") <= F.lit(origin["fecha_inicio_semana"])), feature_mode)
    origin_features = features.filter((F.col("anio") == origin_year) & (F.col("semana_epidemiologica") == origin_week)).cache()
    # Historial mínimo: las cuatro posiciones semanales previas deben existir en la tabla, aunque un valor sea null.
    counts = indexed_observations.filter(F.col("_calendar_idx").between(origin_idx - 4, origin_idx - 1)).groupBy("provincia_id").count()
    feature_rows = origin_features.join(counts, "provincia_id", "left").collect()
    by_province = {r["provincia_id"]: r.asDict(recursive=True) for r in feature_rows}
    case_revisions = observations.filter((F.col("anio") == origin_year) & (F.col("semana_epidemiologica") == origin_week)).select(
        "provincia_id", "provincia", "fecha_fin_semana", "fecha_corte"
    ).collect()
    province_rows = {r["provincia_id"]: r.asDict(recursive=True) for r in case_revisions}
    generated = datetime.now(timezone.utc).isoformat()
    alerts = []
    thresholds = manifest.get("thresholds", {})
    low, high = float(thresholds.get("bajo_max", 0.30)), float(thresholds.get("medio_max", 0.70))
    loaded = {}
    if manifest:
        for disease in DISEASES:
            for horizon in (2, 3, 4):
                model_path = uri_join(root, disease, f"h={horizon}")
                if exists(spark, uri_join(model_path, "metadata")):
                    cache_key = (spark.sparkContext.applicationId, model_path, manifest.get("trained_at_utc"))
                    if cache_key not in _MODEL_CACHE:
                        _MODEL_CACHE[cache_key] = PipelineModel.load(model_path)
                    loaded[(disease, horizon)] = _MODEL_CACHE[cache_key]
    scores_by_model = {}
    scoring_features = origin_features
    if province_ids is not None:
        scoring_features = scoring_features.filter(F.col("provincia_id").isin(sorted(province_ids)))
    for (disease, horizon), model in loaded.items():
        used = manifest.get("selected", {}).get(f"{disease}/h={horizon}", {}).get("used_features", FEATURE_COLUMNS)
        predictions = model.transform(scoring_features.select("provincia_id", *used))
        scores_by_model[(disease, horizon)] = {r.provincia_id: float(r.score) for r in predictions.select("provincia_id", vector_to_array("probability")[1].alias("score")).collect()}
    for pid, base in sorted(province_rows.items()):
        if province_ids is not None and pid not in province_ids:
            continue
        feat = by_province.get(pid)
        for disease in DISEASES:
            for horizon in (2, 3, 4):
                target = calendar_by_idx.get(origin_idx + horizon)
                if target is None:
                    # La salida exige semana/fecha objetivo; no inventar calendario al final del rango.
                    continue
                score, state = None, "ok"
                if feat is None or (feat.get("count") or 0) < 4:
                    state = "datos_insuficientes"
                elif not manifest or (disease, horizon) not in loaded:
                    state = "modelo_no_disponible"
                else:
                    score = scores_by_model[(disease, horizon)].get(pid)
                version_for_id = model_version
                alert_id = f"{pid}|{origin_year}|{origin_week:02}|{disease}|{horizon}|{version_for_id}|{run_id}"
                alerts.append({
                    "schema_version": 1, "alerta_id": alert_id, "run_id": run_id, "revision_alerta": 1,
                    "provincia_id": pid, "provincia": base["provincia"], "anio": origin_year,
                    "semana_epidemiologica": origin_week, "fecha_fin_semana": base["fecha_fin_semana"],
                    "enfermedad": disease, "horizonte_semanas": horizon,
                    "anio_objetivo": target["anio"] if target else origin_year,
                    "semana_objetivo": target["semana_epidemiologica"] if target else origin_week,
                    "fecha_inicio_semana_objetivo": target["fecha_inicio_semana"] if target else None,
                    "probabilidad_brote": score, "nivel_riesgo": risk_level(score, low, high), "estado": state,
                    "modelo_version": model_version,
                    "revision_casos": (revisions or {}).get(pid, (1, 1))[0],
                    "revision_clima": (revisions or {}).get(pid, (1, 1))[1],
                    "fecha_corte": base["fecha_corte"], "modo": mode, "generado_en": generated,
                })
    origin_features.unpersist()
    return alerts


def write_alerts(alerts: list[dict], path: str):
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("w", encoding="utf-8") as out:
        for alert in alerts:
            clean = dict(alert)
            for key, value in clean.items():
                if hasattr(value, "isoformat"):
                    clean[key] = value.isoformat()
            out.write(json.dumps(clean, ensure_ascii=False) + "\n")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--historical", default=str(FIXTURES / "historico-semanal"))
    parser.add_argument("--calendar", default=str(FIXTURES / "calendario-mock.json"))
    parser.add_argument("--models", default="models")
    parser.add_argument("--version", default="mock-v1")
    parser.add_argument("--year", type=int, required=True)
    parser.add_argument("--week", type=int, required=True)
    parser.add_argument("--run-id", default="batch-mock")
    parser.add_argument("--mode", choices=["mock", "retrospectivo", "as_of"], default="mock")
    parser.add_argument("--output", default="outputs/alertas-mock.jsonl")
    args = parser.parse_args()
    spark = create_spark()
    try:
        observations = read_historical(spark, args.historical)
        calendar = read_calendar(spark, args.calendar)
        alerts = infer_alerts(observations, calendar, args.models, args.version, args.year, args.week, args.run_id, args.mode)
        write_alerts(alerts, args.output)
        print(json.dumps({"count": len(alerts), "output": args.output, "mode": args.mode}, ensure_ascii=False))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
