"""Offline adapters over Jose Luis's PDF extractors; never download raw sources."""
from __future__ import annotations

import csv
import hashlib
import io
import json
import os
from collections import Counter
from pathlib import Path

import pandas as pd

from ingesta.msp import extraer_tablas as tables
from ingesta.msp import extraer_graficos_dengue as graphs
from ingesta.msp.construir_serie_semanal import construir
from ingesta.msp.unir_series import unir
from ingesta.comun.almacen import Almacen
from infraestructura.audit_sources import inventory


def main():
    mode = os.getenv("DATA_MODE", "mock")
    alm = Almacen()
    view = Path(f"/app/outputs/{mode}")
    view.mkdir(parents=True, exist_ok=True)
    if not (view/"provincias.geojson").exists():
        (view/"provincias.geojson").write_bytes(alm.leer("/raw/cartografia/provincias.geojson"))
    if os.getenv("DATA_MODE", "mock") == "mock":
        print("SOURCES_READY mode=mock source=fixtures", flush=True)
        return
    root = Path("/app/data/almacen")
    raw = root / "raw"
    source_inventory = inventory(Path('/app'))
    dataset_sha = source_inventory['dataset_sha256']
    (view/'source-inventory.json').write_text(json.dumps(source_inventory, ensure_ascii=False, indent=2))
    cache = root / "derived/a08ba63"
    cache.mkdir(parents=True, exist_ok=True)
    import inspect
    source_hash = hashlib.sha256(b"".join(Path(m.__file__).read_bytes().replace(b"\r\n", b"\n") for m in (tables, graphs)) +
                                 inspect.getsource(construir).encode() + inspect.getsource(unir).encode()).hexdigest()[:12]
    adapter_hash = hashlib.sha256(Path(__file__).read_bytes().replace(b"\r\n", b"\n")).hexdigest()[:12]
    alm = Almacen()
    if (cache/"quality.json").exists():
        previous = json.loads((cache/"quality.json").read_text())
        if previous.get("dataset_sha256") == dataset_sha and previous.get("extractor_revision") == source_hash and previous.get("adapter_revision") == adapter_hash and alm.existe(previous.get('curated_series', '/missing')):
            (view/'ingestion.json').write_text(json.dumps(previous, ensure_ascii=False, indent=2))
            print("SOURCES_READY mode=real source=reused commit=a08ba63", flush=True)
            return
    records = [json.loads(x) for x in (raw / "msp/manifest_descargas.jsonl").read_text().splitlines() if x.strip()]
    accum, points, calibration, failures = [], [], [], []
    for i, reg in enumerate(records, 1):
        path = root / reg["ruta"].lstrip("/")
        content = path.read_bytes()
        digest = hashlib.sha256(content).hexdigest()
        if digest != reg["sha256"]:
            raise ValueError(f"SHA256 mismatch: {path}")
        target = cache / f"{digest}-{source_hash}.json"
        if target.exists():
            result = json.loads(target.read_text())
        else:
            try:
                a, _ = tables.procesar_pdf(content, reg["tipo"], reg)
                p, c = graphs.procesar_pdf(content, reg) if reg["tipo"] == "vectores" else ([], [])
                result = {"accum": a, "points": p, "calibration": c}
            except Exception as exc:
                result = {"accum": [], "points": [], "calibration": [], "error": str(exc), "url": reg.get("url")}
            target.write_text(json.dumps(result, ensure_ascii=False))
        accum.extend(result["accum"])
        points.extend(result["points"])
        calibration.extend(result["calibration"])
        if result.get("error"):
            failures.append(result)
        if i % 10 == 0 or i == len(records):
            print(json.dumps({"processed_pdfs": i, "total": len(records), "table_rows": len(accum), "graph_points": len(points), "errors": len(failures)}), flush=True)
    a = pd.DataFrame(accum)
    # Only nationally reconciled tables and calibrated graph points enter the series.
    accepted = a[a.estado == "ok"].copy()
    weekly = construir(accepted)
    g = pd.DataFrame(points)
    g = g[(g.estado_grafico == "ok") & g.flag.fillna("").eq("")].copy()
    g = g[g.anio.between(2020, 2026) & g.gaceta_anio.notna() & g.gaceta_se.notna() &
          ((g.anio < g.gaceta_anio) | ((g.anio == g.gaceta_anio) & (g.semana_epidemiologica <= g.gaceta_se)))].copy()
    # Upstream unir_series reads CSV empty flags as NaN. Preserve that API convention.
    g["flag"] = None
    series = unir(weekly, g)
    # HTTP Last-Modified is a retrieval artefact, not a verified publication date.
    series['disponible_desde'] = None
    curated = f'/processed/_sources/{dataset_sha[:12]}'
    report = {
        "mock": False, "source_commit": "a08ba63", "pdfs_sha256_verified": len(records),
        "extractor_revision": source_hash, "errors": failures,
        "adapter_revision": adapter_hash,
        "dataset_sha256": dataset_sha, "curated_series": curated + '/serie_msp_provincia_semana.csv',
        "table_status": dict(Counter(a.estado.fillna("missing"))),
        "calibration_status": dict(Counter(c.get("estado") for c in calibration)),
        "weekly_rows": len(series), "weekly_non_null_cases": int(series.casos.notna().sum()),
        "coverage": [{"disease": e, "year": int(y), "rows": len(v), "observed": int(v.casos.notna().sum())}
                     for (e, y), v in series.groupby(["enfermedad", "anio"])],
        "availability_warning": "Retrospective PDF snapshots; Last-Modified is not verified historical publication time; as-of unavailable.",
        "missing_sources": [s for s in ("openmeteo", "sentinel1") if not (raw/s).exists()],
    }
    alm = Almacen()
    for name, frame in (("acumulados_verificados", accepted), ("casos_semanales", weekly),
                        ("dengue_graficos", g), ("dengue_graficos_calibracion", pd.DataFrame(calibration))):
        alm.escribir(f"{curated}/tablas_extraidas/{name}.csv", frame.to_csv(index=False).encode())
    alm.escribir(report['curated_series'], series.to_csv(index=False).encode())
    report["population"] = "INEC 2022 reference provided in repository; secondary transcription, constant density; not historical as-of."
    alm.escribir("/processed/_metadata/ingesta-a08ba63.json", json.dumps(report, ensure_ascii=False, indent=2).encode())
    (cache/"quality.json").write_text(json.dumps(report, ensure_ascii=False, indent=2))
    (view/'ingestion.json').write_text(json.dumps(report, ensure_ascii=False, indent=2))
    print(json.dumps(report, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
