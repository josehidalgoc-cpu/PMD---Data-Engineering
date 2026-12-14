"""Construcción de eventos Kafka del contrato v1 (§5) a partir de filas del Parquet histórico.

Funciones puras (sin Kafka): se usan en el productor, en el consumidor de prueba y en los tests.
"""
from __future__ import annotations

import json
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any


SCHEMA_VERSION = 1
TOPIC_CASOS = "casos-reportados"
TOPIC_CLIMA = "clima"
_DIR = Path(__file__).resolve().parent.parent / "contratos" / "schemas"
SCHEMAS = {TOPIC_CASOS: json.loads((_DIR / "casos_reportados.schema.json").read_text()),
           TOPIC_CLIMA: json.loads((_DIR / "clima.schema.json").read_text())}


def clave(provincia_id: str, anio: int, semana: int) -> str:
    return f"{provincia_id}|{anio}|{int(semana):02d}"


def event_id(topic: str, provincia_id: str, anio: int, semana: int, revision: int) -> str:
    return f"{topic}|{provincia_id}|{anio}|{int(semana):02d}|{revision}"


def _fecha(v) -> str:
    return v.isoformat() if isinstance(v, (date, datetime)) else str(v)


def _ts(v) -> str | None:
    if v is None:
        return None
    if isinstance(v, datetime):
        v = v.replace(tzinfo=timezone.utc) if v.tzinfo is None else v.astimezone(timezone.utc)
        return v.strftime("%Y-%m-%dT%H:%M:%SZ")
    return str(v)


def _num(v) -> Any:
    if v is None:
        return None
    if isinstance(v, float) and (v != v or v in (float("inf"), float("-inf"))):
        return None
    return v


def _entero(v):
    return None if v is None else int(v)


def evento_casos(f: dict, revision: int = 1) -> dict:
    return {
        "schema_version": SCHEMA_VERSION,
        "event_id": event_id(TOPIC_CASOS, f["provincia_id"], f["anio"], f["semana_epidemiologica"], revision),
        "revision": revision, "provincia_id": f["provincia_id"], "provincia": f["provincia"],
        "anio": int(f["anio"]), "semana_epidemiologica": int(f["semana_epidemiologica"]),
        "fecha_inicio_semana": _fecha(f["fecha_inicio_semana"]), "fecha_fin_semana": _fecha(f["fecha_fin_semana"]),
        "casos_dengue": _entero(f.get("casos_dengue")), "casos_leptospirosis": _entero(f.get("casos_leptospirosis")),
        "fecha_corte": _fecha(f["fecha_corte"]),
        "casos_dengue_disponible_desde": _ts(f.get("casos_dengue_disponible_desde")),
        "casos_leptospirosis_disponible_desde": _ts(f.get("casos_leptospirosis_disponible_desde")),
    }


def evento_clima(f: dict, revision: int = 1) -> dict:
    return {
        "schema_version": SCHEMA_VERSION,
        "event_id": event_id(TOPIC_CLIMA, f["provincia_id"], f["anio"], f["semana_epidemiologica"], revision),
        "revision": revision, "provincia_id": f["provincia_id"], "provincia": f["provincia"],
        "anio": int(f["anio"]), "semana_epidemiologica": int(f["semana_epidemiologica"]),
        "fecha_inicio_semana": _fecha(f["fecha_inicio_semana"]), "fecha_fin_semana": _fecha(f["fecha_fin_semana"]),
        "lluvia_mm": _num(f.get("lluvia_mm")), "temperatura_media_c": _num(f.get("temperatura_media_c")),
        "humedad_media_pct": _num(f.get("humedad_media_pct")), "agua_estancada_pct": _num(f.get("agua_estancada_pct")),
        "densidad_poblacional": _num(f.get("densidad_poblacional")),
        "fecha_corte": _fecha(f["fecha_corte"]), "clima_disponible_desde": _ts(f.get("clima_disponible_desde")),
    }


def validar(topic: str, ev: dict) -> list[str]:
    """Errores de esquema + coherencia clave/event_id. Lista vacía = válido."""
    import jsonschema
    v = jsonschema.Draft7Validator(SCHEMAS[topic])
    errs = [e.message for e in v.iter_errors(ev)]
    if not errs:
        exp = event_id(topic, ev["provincia_id"], ev["anio"], ev["semana_epidemiologica"], ev["revision"])
        if ev["event_id"] != exp:
            errs.append(f"event_id {ev['event_id']} != {exp}")
    return errs


def serializar(ev: dict) -> bytes:
    return json.dumps(ev, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
