#!/usr/bin/env python3
"""Wait for scored mock alerts, smoke-render the page, then start Streamlit."""
from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

from dashboard.data import load_jsonl


alerts_path = Path(os.environ.get("ALERTS_PATH", "/app/streaming/output/alertas-mock.jsonl"))
data_mode = os.getenv("DATA_MODE", "mock")
deadline = time.monotonic() + int(os.environ.get("DASHBOARD_READY_TIMEOUT", "900"))
rows = []
while time.monotonic() < deadline:
    try:
        rows = load_jsonl(str(alerts_path))
    except (OSError, json.JSONDecodeError):
        rows = []
    scored = [row for row in rows if row.get("probabilidad_brote") is not None]
    if len(scored) >= 1 and all(row.get("modo") == data_mode for row in scored):
        break
    time.sleep(2)
else:
    raise SystemExit(f"No hay alertas {data_mode} puntuadas en {alerts_path}; Streamlit no se iniciará")

from streamlit.testing.v1 import AppTest

app = AppTest.from_file("/app/dashboard/app.py", default_timeout=120).run()
if app.exception:
    errors = [getattr(item, "message", str(item)) for item in app.exception]
    raise SystemExit("La página Streamlit falló en AppTest: " + " | ".join(errors))
required_headings = {"Ranking de riesgo", "Casos y lluvia observados"}
rendered_headings = {item.value for item in app.subheader}
if not required_headings.issubset(rendered_headings):
    raise SystemExit(f"La página no renderizó secciones requeridas: {rendered_headings}")
tables = app.get("dataframe")
charts = app.get("plotly_chart")
if not tables or not charts:
    raise SystemExit(f"Faltan tabla de ranking o gráficos: tables={len(tables)} charts={len(charts)}")
table_value = tables[0].value
if getattr(table_value, "empty", True) or "Score" not in getattr(table_value, "columns", []):
    raise SystemExit("El ranking renderizado está vacío o no contiene scores")
print(json.dumps({
    "dashboard_rendered": True,
    "data_mode": data_mode,
    "alerts": len(rows),
    "scored_alerts": len([row for row in rows if row.get("probabilidad_brote") is not None]),
    "sections": sorted(required_headings),
    "ranking_rows": int(len(table_value)),
    "plotly_charts": len(charts),
}, ensure_ascii=False), flush=True)

os.execv(sys.executable, [
    sys.executable, "-m", "streamlit", "run", "/app/dashboard/app.py",
    "--server.address=0.0.0.0", "--server.port=8501",
])
