"""Lectura y preparación de alertas para la interfaz, sin estado de sesión durable."""
from __future__ import annotations

import json
from pathlib import Path


def load_jsonl(path: str) -> list[dict]:
    target = Path(path)
    if not target.exists():
        return []
    rows = []
    for line in target.read_text(encoding="utf-8").splitlines():
        if line.strip():
            rows.append(json.loads(line))
    return rows


def latest_alert_revisions(rows: list[dict]) -> list[dict]:
    latest = {}
    for row in rows:
        key = row["alerta_id"]
        previous = latest.get(key)
        if previous is None or int(row.get("revision_alerta", 0)) > int(previous.get("revision_alerta", 0)):
            latest[key] = row
    return list(latest.values())


def filter_alerts(rows: list[dict], *, run_id=None, model_version=None, disease=None, origin=None, horizon=None):
    filtered = latest_alert_revisions(rows)
    if run_id: filtered = [r for r in filtered if r.get("run_id") == run_id]
    if model_version: filtered = [r for r in filtered if r.get("modelo_version") == model_version]
    if disease: filtered = [r for r in filtered if r.get("enfermedad") == disease]
    if origin: filtered = [r for r in filtered if f"{r.get('anio')}|{int(r.get('semana_epidemiologica',0)):02}" == origin]
    if horizon: filtered = [r for r in filtered if int(r.get("horizonte_semanas", 0)) == int(horizon)]
    return filtered


def rank_alerts(rows: list[dict]):
    scored = [r for r in rows if r.get("probabilidad_brote") is not None]
    return sorted(scored, key=lambda r: (-float(r["probabilidad_brote"]), r["provincia_id"]))
