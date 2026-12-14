"""Entrenamiento MLlib con cortes temporales y manifiesto reproducible."""
from __future__ import annotations

import argparse
import json
import math
import hashlib
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
from pyspark.ml.feature import Imputer, VectorAssembler
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, IntegerType, StringType, StructField, StructType

from .features import DISEASES, FEATURE_COLUMNS, build_training_frame
from .spark import create_spark
from .validation import read_historical
from .storage import join as uri_join, write_json

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "contratos" / "fixtures"
CALENDAR_SCHEMA = StructType([
    StructField("anio", IntegerType(), False),
    StructField("semana_epidemiologica", IntegerType(), False),
    StructField("fecha_inicio_semana", DateType(), False),
    StructField("fecha_fin_semana", DateType(), False),
    StructField("calendario", StringType(), True),
])


def read_calendar(spark, path: str):
    """Carga calendario explícito sin convertirlo en un supuesto calendario MSP."""
    payload = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(payload.get("mock"), bool) or (not payload["mock"] and not payload.get("provenance")):
        raise ValueError("El calendario requiere una marca de procedencia mock/real explícita")
    from datetime import date
    rows = [(
        int(row["anio"]), int(row["semana_epidemiologica"]),
        date.fromisoformat(row["fecha_inicio_semana"]),
        date.fromisoformat(row["fecha_fin_semana"]), row.get("calendario"),
    ) for row in payload["weeks"]]
    return spark.createDataFrame(rows, schema=CALENDAR_SCHEMA).cache()


def metrics(predictions):
    from pyspark.ml.functions import vector_to_array
    rows = predictions.select("label", "prediction", vector_to_array("probability")[1].alias("score")).collect()
    tp = sum(1 for r in rows if r.label == 1 and r.prediction == 1)
    fp = sum(1 for r in rows if r.label == 0 and r.prediction == 1)
    fn = sum(1 for r in rows if r.label == 1 and r.prediction == 0)
    tn = sum(1 for r in rows if r.label == 0 and r.prediction == 0)
    positives = tp + fn
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / positives if positives else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    auc = None
    if len({r.label for r in rows}) == 2:
        auc = float(BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC").evaluate(predictions))
    return {"n": len(rows), "positivos": positives, "negativos": tn + fp, "precision": precision,
            "recall": recall, "f1": f1, "roc_auc": auc, "matriz_confusion": {"tn": tn, "fp": fp, "fn": fn, "tp": tp},
            "tasa_prediccion_positiva": (tp + fp) / len(rows) if rows else None}


def _nonempty_features(frame):
    present = frame.agg(*[F.count(F.col(name)).alias(name) for name in FEATURE_COLUMNS]).first().asDict()
    return [name for name in FEATURE_COLUMNS if present.get(name, 0) > 0]


def _pipeline(algorithm: str, feature_cols):
    imputed = [f"{name}__imputado" for name in feature_cols]
    imputer = Imputer(inputCols=feature_cols, outputCols=imputed, strategy="median")
    assembler = VectorAssembler(inputCols=imputed, outputCol="features", handleInvalid="error")
    if algorithm == "RandomForest":
        classifier = RandomForestClassifier(labelCol="label", featuresCol="features", numTrees=12, maxDepth=5, seed=13)
    else:
        classifier = GBTClassifier(labelCol="label", featuresCol="features", maxIter=12, maxDepth=3, seed=13)
    return Pipeline(stages=[imputer, assembler, classifier])


def _eligible(frame, disease: str, horizon: int, objective_year: int, mode: str, availability_cutoff: str | None = None):
    label = f"y_{disease}_h{horizon}"
    target_year = f"anio_objetivo_{disease}_h{horizon}"
    out = frame.filter(F.col(label).isNotNull() & (F.col(target_year) == objective_year))
    if mode == "as_of":
        available = F.col(f"disponible_desde_{disease}_h{horizon}")
        if availability_cutoff is None:
            out = out.filter(available.isNotNull())
        else:
            out = out.filter(available.isNotNull() & (available <= F.to_timestamp(F.lit(availability_cutoff))))
    return out.withColumnRenamed(label, "label").select(*FEATURE_COLUMNS, "label")


def purge_boundary(frame, training, disease, horizon, first_objective_year):
    """No training label may reach the earliest origin of the following cohort."""
    target_year = f'anio_objetivo_{disease}_h{horizon}'
    first_origin = frame.filter(F.col(target_year) == first_objective_year).agg(F.min('fecha_inicio_semana')).first()[0]
    if first_origin is None:
        return training
    return training.filter(F.col(f'fecha_objetivo_{disease}_h{horizon}') < F.lit(first_origin))


def train_evaluate(historical_path: str, calendar_path: str, output_path: str, mode: str = "retrospectivo", model_version: str = "mock-v1", data_mode: str = "mock"):
    if data_mode not in {"mock", "real"} or (data_mode == "real" and model_version.startswith("mock")):
        raise ValueError("Data mode and model version are inconsistent")
    if bool(json.loads(Path(calendar_path).read_text())["mock"]) != (data_mode == "mock"):
        raise ValueError("El calendario y el dataset deben tener la misma procedencia")
    spark = create_spark()
    try:
        observations = read_historical(spark, historical_path).cache()
        calendar = read_calendar(spark, calendar_path)
        frame = build_training_frame(observations, calendar, mode=mode).cache()
        frame.count()
        results, selected = [], {}
        # Validación temporal con objetivo 2024: el modelo ve únicamente objetivos <=2023.
        for disease in DISEASES:
            for horizon in (2, 3, 4):
                print(json.dumps({"training": disease, "horizon": horizon, "data_mode": data_mode}), flush=True)
                train = frame.filter(F.col(f"anio_objetivo_{disease}_h{horizon}") <= 2023)
                train = purge_boundary(frame, train, disease, horizon, 2024)
                if mode == "as_of":
                    train = train.filter(F.col(f"disponible_desde_{disease}_h{horizon}").isNotNull() &
                                         (F.col(f"disponible_desde_{disease}_h{horizon}") <= F.to_timestamp(F.lit("2023-12-31 23:59:59"))))
                valid = _eligible(frame, disease, horizon, 2024, mode)
                counts = train.filter(F.col(f"y_{disease}_h{horizon}").isNotNull()).groupBy(f"y_{disease}_h{horizon}").count().collect()
                classes = {int(r[0]) for r in counts}
                active_validation = _nonempty_features(train.filter(F.col(f"y_{disease}_h{horizon}").isNotNull()))
                valid_count = valid.count()
                if len(classes) != 2 or not active_validation or not valid_count:
                    for algo in ("RandomForest", "GBT"):
                        results.append({"disease": disease, "horizon": horizon, "algorithm": algo, "validation": None,
                                        "status": "soporte_insuficiente", "clases_entrenamiento": sorted(classes), "n_validation": valid_count})
                    continue
                train = train.filter(F.col(f"y_{disease}_h{horizon}").isNotNull()).withColumnRenamed(f"y_{disease}_h{horizon}", "label").select(*FEATURE_COLUMNS, "label")
                candidates = []
                for algo in ("RandomForest", "GBT"):
                    print(json.dumps({"fit": algo, "disease": disease, "horizon": horizon, "features": len(active_validation)}), flush=True)
                    model = _pipeline(algo, active_validation).fit(train)
                    scored = model.transform(valid)
                    report = metrics(scored)
                    eligible = report["precision"] >= 0.20 and (report["tasa_prediccion_positiva"] or 0) < 0.95
                    item = {"disease": disease, "horizon": horizon, "algorithm": algo, "validation": report,
                            "selection_eligible": eligible, "status": "ok" if report["n"] else "validacion_vacia"}
                    results.append(item)
                    candidates.append((eligible, report["recall"], report["f1"], report["roc_auc"] or -1, algo))
                eligible = [c for c in candidates if c[0]]
                winner = max(eligible or candidates, key=lambda c: (c[1], c[2], c[3]))[4]
                selected[(disease, horizon)] = winner

                # Informe test 2025–26 con algoritmo ya fijado por validación; no selecciona.
                train_all = frame.filter(F.col(f"anio_objetivo_{disease}_h{horizon}") <= 2024)
                train_all = purge_boundary(frame, train_all, disease, horizon, 2025)
                if mode == "as_of":
                    train_all = train_all.filter(F.col(f"disponible_desde_{disease}_h{horizon}").isNotNull() &
                                                 (F.col(f"disponible_desde_{disease}_h{horizon}") <= F.to_timestamp(F.lit("2024-12-31 23:59:59"))))
                train_all = train_all.filter(F.col(f"y_{disease}_h{horizon}").isNotNull())
                active_final = _nonempty_features(train_all)
                train_all = train_all.withColumnRenamed(f"y_{disease}_h{horizon}", "label").select(*FEATURE_COLUMNS, "label")
                test = frame.filter(F.col(f"anio_objetivo_{disease}_h{horizon}").between(2025, 2026) & F.col(f"y_{disease}_h{horizon}").isNotNull())
                test = test.withColumnRenamed(f"y_{disease}_h{horizon}", "label").select(*FEATURE_COLUMNS, "label")
                if len(active_final) > 0 and train_all.select("label").distinct().count() >= 2 and train_all.count() > 0:
                    # Freeze the winner after validation; the test period is used once
                    # for the selected model and never to compare/select algorithms.
                    fixed_model = _pipeline(winner, active_final).fit(train_all)
                    test_metrics = metrics(fixed_model.transform(test)) if test.count() else None
                    model_dir = uri_join(output_path, model_version, disease, f"h={horizon}")
                    fixed_model.write().overwrite().save(model_dir)
                    results.append({"disease": disease, "horizon": horizon, "algorithm_seleccionado": winner,
                                    "test_2025_2026": test_metrics, "status_test": "ok" if test.count() else "test_sin_etiquetas",
                                    "persistencia": "guardada; recarga independiente pendiente"})
                    selected[(disease, horizon)] = {"algorithm": winner, "path": str(model_dir), "test": test_metrics,
                                                    "used_features": active_final,
                                                    "excluded_all_null": sorted(set(FEATURE_COLUMNS) - set(active_final))}
                    print(json.dumps({"model_saved": model_dir, "winner": winner, "test": test_metrics}), flush=True)

        manifest = {"mock": data_mode == "mock", "model_version": model_version, "code_revision": "working-tree-uncommitted",
                    "code_sha256": hashlib.sha256(Path(__file__).read_bytes() + Path(__file__).with_name("features.py").read_bytes()).hexdigest(),
                    "runtime": {"python": sys.version.split()[0], "spark": spark.version,
                                "java": spark._jvm.java.lang.System.getProperty("java.version")},
                    "trained_at_utc": datetime.now(timezone.utc).isoformat(),
                    "source": historical_path, "calendar": calendar_path, "mode": mode,
                    "feature_columns": FEATURE_COLUMNS, "missing_policy": "imputación mediana ajustada dentro de Pipeline por corte; columnas totalmente nulas excluidas; nulos no son cero",
                    "validation": "objetivo 2024; entrenamiento objetivo <=2023; purga de etiquetas que alcanzan el primer origen de validacion; validacion no aleatoria; misma purga antes de test 2025",
                    "test": f"objetivo 2025-2026; separado de selección; datos {data_mode}; snapshot retrospectivo",
                    "thresholds": {"bajo_max": 0.30, "medio_max": 0.70, "source": "provisionales del contrato, no calibrados"},
                    "selection_rule": "max recall con precision >=0.20 y tasa positiva <0.95; desempate F1 y AUC; si ninguno elegible, recall/F1/AUC",
                    "results": results, "selected": {f"{disease}/h={h}": val for (disease, h), val in selected.items()}}
        if data_mode == "real":
            quality_path = Path("/app/outputs/real/quality.json")
            quality = json.loads(quality_path.read_text())
            manifest["complete_inputs"] = quality["complete_inputs"]
            manifest["missing_sources"] = quality["missing_sources"]
            manifest["source_commit"] = quality["source_commit"]
            manifest['dataset_sha256'] = quality['dataset_sha256']
            manifest['data_version'] = quality['data_version']
            manifest['contract_exceptions'] = quality['contract_exceptions']
            manifest['availability_policy'] = quality['availability_policy']
            manifest["scope"] = "real retrospective partial-input evaluation; not operational as-of"
        path = uri_join(output_path, model_version, "manifest.json")
        write_json(spark, path, manifest)
        print(json.dumps({"manifest": str(path), "results": results}, indent=2, ensure_ascii=False, default=str))
        return manifest
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--historical", default=str(FIXTURES / "historico-semanal"))
    parser.add_argument("--calendar", default=str(FIXTURES / "calendario-mock.json"))
    parser.add_argument("--output", default=str(ROOT / "models"))
    parser.add_argument("--mode", choices=["retrospectivo", "as_of"], default="retrospectivo")
    parser.add_argument("--model-version", default="mock-v1")
    parser.add_argument("--data-mode", choices=["mock", "real"], default="mock")
    args = parser.parse_args()
    train_evaluate(args.historical, args.calendar, args.output, args.mode, args.model_version, args.data_mode)


if __name__ == "__main__":
    main()
