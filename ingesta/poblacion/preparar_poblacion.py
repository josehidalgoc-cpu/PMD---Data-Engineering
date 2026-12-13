"""Une población (Censo 2022, CSV de data/static) con área geodésica -> /raw/poblacion/poblacion_provincias.csv.

La población NO se inventa: el CSV de plantilla debe completarse con los resultados del Censo 2022
del INEC (visualizador https://www.censoecuador.gob.ec). El script falla si hay vacíos.
Nota de método (se copia al manifiesto): densidad constante en todo el periodo (año de referencia
2022); no se usan proyecciones posteriores al momento de predicción.
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import sys

from ingesta.comun.almacen import Almacen
from ingesta.comun.provincias import IDS


def construir(filas: list[dict], areas: dict[str, float]) -> list[dict]:
    pob = {f["provincia_id"].zfill(2): f for f in filas}
    vacias = [i for i in IDS if not str(pob.get(i, {}).get("poblacion", "")).strip()]
    if vacias:
        raise SystemExit(f"Falta población en provincia_id: {vacias} (completa data/static/poblacion_censo2022.csv)")
    out = []
    for i in IDS:
        p = int(float(pob[i]["poblacion"]))
        out.append({"provincia_id": i, "poblacion": p, "anio_referencia": int(pob[i]["anio_referencia"]),
                    "area_km2": areas[i], "densidad_poblacional": round(p / areas[i], 4),
                    "fuente_poblacion": pob[i]["fuente"], "fuente_area": "geodésica WGS84 sobre provincias.geojson"})
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--csv", default="data/static/poblacion_censo2022.csv")
    a = ap.parse_args(argv)
    alm = Almacen()
    areas = json.loads(alm.leer("/raw/cartografia/areas_km2.json"))
    filas = construir(list(csv.DictReader(open(a.csv, encoding="utf-8"))), areas)
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=list(filas[0]))
    w.writeheader()
    w.writerows(filas)
    alm.escribir("/raw/poblacion/poblacion_provincias.csv", buf.getvalue().encode("utf-8"))
    print("poblacion_provincias.csv escrito")
    return 0


if __name__ == "__main__":
    sys.exit(main())
