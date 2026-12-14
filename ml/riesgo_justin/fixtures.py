"""Genera solo fixtures de prueba: no son observaciones epidemiológicas."""
from __future__ import annotations

import argparse
import json
import math
import shutil
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from .schemas import HISTORICAL_SCHEMA, PROVINCIAS
from .spark import create_spark
from .validation import validate_historical


CUTOFF = date(2026, 11, 30)
ROOT = Path(__file__).resolve().parents[2] / "contratos" / "fixtures"


def synthetic_calendar():
    rows = []
    for year in range(2020, 2027):
        day = date(year, 1, 1)
        first_sunday = day + timedelta(days=(6 - day.weekday()) % 7)
        start, week = first_sunday, 1
        while start.year == year and start + timedelta(days=6) <= CUTOFF:
            rows.append({"anio": year, "semana_epidemiologica": week,
                         "fecha_inicio_semana": start,
                         "fecha_fin_semana": start + timedelta(days=6),
                         "calendario": "MOCK_NO_OFICIAL"})
            start += timedelta(days=7)
            week += 1
    return rows


def _make_rows(calendar):
    rows = []
    for pidx, (pid, pname) in enumerate(PROVINCIAS):
        for cal in calendar:
            y, w, start = cal["anio"], cal["semana_epidemiologica"], cal["fecha_inicio_semana"]
            t = (y - 2020) * 53 + w
            rain = round(15 + 12 * math.sin((t + pidx) / 5) + (28 if t % 39 in (0, 1) else 0), 2)
            dengue = max(0, int(4 + pidx % 7 + 5 * math.sin((t + pidx) / 8) + (30 if t % 39 in (2, 3) and pidx % 3 == 0 else 0)))
            lepto = max(0, int(1 + pidx % 3 + 2 * math.sin((t + pidx) / 11) + (9 if t % 47 == 4 and pidx % 4 == 0 else 0)))
            if t % 31 == 0:
                dengue = None
            if t % 37 == 0:
                lepto = None
            if t % 29 == 0:
                rain_value = None
            else:
                rain_value = rain
            corte = CUTOFF
            rows.append((pid, pname, y, w, start, start + timedelta(days=6), dengue, lepto,
                         rain_value, round(23 + pidx % 8 + math.sin(t / 9), 2),
                         None if t % 43 == 0 else float(58 + (t % 35)),
                         None if t % 41 == 0 else float((t * 3 + pidx) % 80),
                         None if t % 61 == 0 else round(10 + pidx * 8.5, 2), corte,
                         None, None, None))
    return rows


def _write_jsonl(path: Path, rows):
    path.write_text("".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows), encoding="utf-8")


def generate(root: Path = ROOT):
    root.mkdir(parents=True, exist_ok=True)
    calendar = synthetic_calendar()
    (root / "calendario-mock.json").write_text(
        json.dumps({"mock": True, "warning": "No es calendario oficial MSP", "weeks": calendar},
                   ensure_ascii=False, indent=2, default=str), encoding="utf-8")

    spark = create_spark()
    try:
        source_path = root / "historical-source.tmp.jsonl"
        fields = HISTORICAL_SCHEMA.fieldNames()
        with source_path.open("w", encoding="utf-8") as source:
            for values in _make_rows(calendar):
                source.write(json.dumps(dict(zip(fields, values)), default=str) + "\n")
        # Spark lee el JSON con el motor JVM: no requiere worker Python para crear el DataFrame.
        df = spark.read.schema(HISTORICAL_SCHEMA).json(str(source_path))
        issues = validate_historical(df, require_24=True)
        if issues:
            raise ValueError("Fixture histórico inválido: " + "; ".join(issues))
        # Spark/Hadoop en Windows requiere winutils.exe para FileOutputCommitter.
        # Spark crea y valida el DataFrame; PyArrow escribe el Parquet local del fixture.
        import pyarrow as pa
        import pyarrow.dataset as ds
        arrow_types = {
            "provincia_id": pa.string(), "provincia": pa.string(), "anio": pa.int32(),
            "semana_epidemiologica": pa.int32(), "fecha_inicio_semana": pa.date32(),
            "fecha_fin_semana": pa.date32(), "casos_dengue": pa.int32(),
            "casos_leptospirosis": pa.int32(), "lluvia_mm": pa.float64(),
            "temperatura_media_c": pa.float64(), "humedad_media_pct": pa.float64(),
            "agua_estancada_pct": pa.float64(), "densidad_poblacional": pa.float64(),
            "fecha_corte": pa.date32(),
            "casos_dengue_disponible_desde": pa.timestamp("us", tz="UTC"),
            "casos_leptospirosis_disponible_desde": pa.timestamp("us", tz="UTC"),
            "clima_disponible_desde": pa.timestamp("us", tz="UTC"),
        }
        arrow_schema = pa.schema([pa.field(f.name, arrow_types[f.name], nullable=f.nullable)
                                  for f in HISTORICAL_SCHEMA.fields])
        rows = [row.asDict(recursive=True) for row in df.collect()]
        table = pa.Table.from_pylist(rows, schema=arrow_schema)
        parquet_path = root / "historico-semanal"
        if parquet_path.exists():
            if parquet_path.resolve().parent != root.resolve():
                raise ValueError("Ruta de salida inesperada; no se elimina")
            shutil.rmtree(parquet_path)
        partition_schema = pa.schema([pa.field("anio", pa.int32()), pa.field("semana_epidemiologica", pa.int32())])
        ds.write_dataset(table, base_dir=str(parquet_path), format="parquet",
                         partitioning=ds.partitioning(partition_schema, flavor="hive"),
                         max_rows_per_file=1000, max_rows_per_group=1000)
        count = len(rows)
        source_path.unlink(missing_ok=True)
    finally:
        spark.stop()

    manual = {
        "mock": True,
        "warning": "Serie corta inventada para cálculos manuales; no es dato epidemiológico",
        "calendar": "MOCK_NO_OFICIAL",
        "rows": [
            {"provincia_id": "09", "anio": 2023, "semana_epidemiologica": 51, "fecha_inicio_semana": "2023-12-17", "casos_dengue": 0, "casos_leptospirosis": None, "lluvia_mm": 0.0},
            {"provincia_id": "09", "anio": 2023, "semana_epidemiologica": 52, "fecha_inicio_semana": "2023-12-24", "casos_dengue": 2, "casos_leptospirosis": 0, "lluvia_mm": 10.0},
            {"provincia_id": "09", "anio": 2023, "semana_epidemiologica": 53, "fecha_inicio_semana": "2023-12-31", "casos_dengue": None, "casos_leptospirosis": 1, "lluvia_mm": None},
            {"provincia_id": "09", "anio": 2024, "semana_epidemiologica": 1, "fecha_inicio_semana": "2024-01-07", "casos_dengue": 3, "casos_leptospirosis": 2, "lluvia_mm": 30.0},
            {"provincia_id": "09", "anio": 2024, "semana_epidemiologica": 2, "fecha_inicio_semana": "2024-01-14", "casos_dengue": 7, "casos_leptospirosis": 3, "lluvia_mm": 40.0},
        ]
    }
    (root / "serie-manual-mock.json").write_text(json.dumps(manual, ensure_ascii=False, indent=2), encoding="utf-8")
    key = "09|2025|02"
    common = {"schema_version": 1, "provincia_id": "09", "provincia": "Guayas",
              "anio": 2025, "semana_epidemiologica": 2, "fecha_inicio_semana": "2025-01-05",
              "fecha_fin_semana": "2025-01-11", "fecha_corte": "2026-11-30"}
    cases = [{**common, "event_id": f"casos-reportados|{key}|1", "revision": 1,
              "casos_dengue": 0, "casos_leptospirosis": None,
              "casos_dengue_disponible_desde": None, "casos_leptospirosis_disponible_desde": None},
             {**common, "event_id": f"casos-reportados|{key}|1", "revision": 1,
              "casos_dengue": 0, "casos_leptospirosis": None,
              "casos_dengue_disponible_desde": None, "casos_leptospirosis_disponible_desde": None},
             {**common, "event_id": f"casos-reportados|{key}|2", "revision": 2,
              "casos_dengue": 3, "casos_leptospirosis": None,
              "casos_dengue_disponible_desde": None, "casos_leptospirosis_disponible_desde": None}]
    climate = [{**common, "event_id": f"clima|{key}|1", "revision": 1,
                "lluvia_mm": None, "temperatura_media_c": 27.5, "humedad_media_pct": 82.0,
                "agua_estancada_pct": None, "densidad_poblacional": 250.0,
                "clima_disponible_desde": None}]
    # Orden de prueba: clima antes de casos; revisión antigua al final.
    _write_jsonl(root / "casos-reportados.jsonl", cases)
    _write_jsonl(root / "clima.jsonl", climate)
    _write_jsonl(root / "casos-reportados-mezclados.jsonl", [cases[2], cases[0], cases[1]])
    alerts = [{"mock": True, "schema_version": 1, "alerta_id": f"09|2025|02|dengue|{h}|mock-v0|fixture",
               "run_id": "fixture", "revision_alerta": 1, "provincia_id": "09", "provincia": "Guayas",
               "anio": 2025, "semana_epidemiologica": 2, "fecha_fin_semana": "2025-01-11",
               "enfermedad": "dengue", "horizonte_semanas": h, "anio_objetivo": 2025,
               "semana_objetivo": 2 + h, "fecha_inicio_semana_objetivo": (date(2025, 1, 5) + timedelta(weeks=h)).isoformat(),
               "probabilidad_brote": (0.2, 0.5, 0.8)[h-2], "nivel_riesgo": ("bajo", "medio", "alto")[h-2],
               "estado": "ok", "modelo_version": "mock-v0", "revision_casos": 2,
               "revision_clima": 1, "fecha_corte": "2026-11-30", "modo": "mock",
               "generado_en": "2026-12-09T00:00:00Z"} for h in (2, 3, 4)]
    _write_jsonl(root / "alertas-mock.jsonl", alerts)
    # Sin polígonos artificiales: permite verificar IDs; el mapa debe declarar falta de geometría.
    geo = {"type": "FeatureCollection", "mock": True, "warning": "No contiene geometrías; solo valida IDs",
           "features": [{"type": "Feature", "id": pid, "properties": {"provincia_id": pid, "provincia": name}, "geometry": None}
                        for pid, name in PROVINCIAS]}
    (root / "provincias-sin-geometria-mock.geojson").write_text(json.dumps(geo, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    manifest = {"mock": True, "warning": "Datos deterministas inventados para validar software; no son evidencia epidemiológica",
                "schema_version": 1, "row_count": count, "province_count": 24,
                "first_week": str(calendar[0]["fecha_inicio_semana"]), "last_week": str(calendar[-1]["fecha_inicio_semana"]),
                "cutoff": str(CUTOFF), "calendar": "MOCK_NO_OFICIAL", "null_handling": "null distinto de cero",
                "sources": [], "validation": "correcta"}
    (root / "manifiesto-calidad-mock.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    (root / 'historico-semanal/_SUCCESS').touch()
    return manifest


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, default=ROOT)
    args = parser.parse_args()
    print(json.dumps(generate(args.output), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()












