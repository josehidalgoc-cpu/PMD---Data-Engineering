"""CHIRPS diario desde Google Earth Engine -> lluvia diaria promedio por provincia (mm).

Alternativa a descargar_chirps.py (ERDDAP de NOAA) cuando ese servidor no responde. Misma salida y columnas:
/raw/chirps/lluvia_diaria_provincia.csv (provincia_id, fecha, lluvia_mm, celdas, cobertura_pct, metodo_espacial).

Fuente: UCSB-CHG/CHIRPS/DAILY (0,05°). Valor provincial = media de las celdas dentro del polígono
(reduceRegions, escala nativa ~5,5 km). La copia de GEE se actualiza con retraso (consigna 3.x): los días
posteriores a la última imagen disponible NO se escriben (quedan null aguas abajo, nunca 0).
Uso: python -m ingesta.chirps.gee_chirps --proyecto ID_GEE --desde 2019-12-01 --hasta 2026-11-30
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import sys
import time
from datetime import date

from ingesta.comun.almacen import Almacen

COLECCION = "UCSB-CHG/CHIRPS/DAILY"
ESCALA_M = 5566
RUTA_SALIDA = "/raw/chirps/lluvia_diaria_provincia.csv"
COLS = ["provincia_id", "fecha", "lluvia_mm", "celdas", "cobertura_pct", "metodo_espacial"]


def meses(desde: date, hasta: date):
    a, m = desde.year, desde.month
    while (a, m) <= (hasta.year, hasta.month):
        ini = max(desde, date(a, m, 1))
        sig = date(a + (m == 12), m % 12 + 1, 1)
        yield ini, min(hasta, date.fromordinal(sig.toordinal() - 1))
        a, m = sig.year, sig.month


def filas_mes(ee, provs, ini: date, fin: date) -> list[dict]:
    col = ee.ImageCollection(COLECCION).filterDate(ini.isoformat(), date.fromordinal(fin.toordinal() + 1).isoformat())
    red = ee.Reducer.mean().combine(ee.Reducer.count(), sharedInputs=True)

    def por_dia(img):
        fecha = img.date().format("YYYY-MM-dd")
        return (img.select("precipitation").reduceRegions(collection=provs, reducer=red, scale=ESCALA_M)
                .map(lambda f: ee.Feature(None, {"provincia_id": f.get("provincia_id"), "fecha": fecha,
                                                  "mean": f.get("mean"), "count": f.get("count")})))

    info = col.map(por_dia).flatten().getInfo()
    out = []
    for f in info["features"]:
        p = f["properties"]
        n = int(p.get("count") or 0)
        v = p.get("mean")
        out.append({"provincia_id": p["provincia_id"], "fecha": p["fecha"],
                    "lluvia_mm": None if v is None or n == 0 else round(float(v), 3),
                    "celdas": n, "cobertura_pct": 100.0 if n else 0.0,
                    "metodo_espacial": "gee_media_celdas_en_poligono"})
    return out


def main(argv=None) -> int:
    import ee
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--proyecto", required=True)
    ap.add_argument("--desde", required=True)
    ap.add_argument("--hasta", required=True)
    a = ap.parse_args(argv)
    ee.Initialize(project=a.proyecto)
    alm = Almacen()
    from ingesta.sentinel1.gee_sentinel1_agua import simplificar   # límite de 10 MB por petición a GEE
    fc = simplificar(json.loads(alm.leer("/raw/cartografia/provincias.geojson")))
    provs = ee.FeatureCollection(fc["features"])
    filas = []
    for ini, fin in meses(date.fromisoformat(a.desde), date.fromisoformat(a.hasta)):
        for intento in range(4):
            try:
                nuevas = filas_mes(ee, provs, ini, fin)
                break
            except Exception:  # cuota / timeouts de GEE
                if intento == 3:
                    raise
                time.sleep(20 * (intento + 1))
        filas += nuevas
        print(f"{ini:%Y-%m}: {len(nuevas)} filas")
    filas.sort(key=lambda r: (r["fecha"], r["provincia_id"]))
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=COLS)
    w.writeheader()
    w.writerows(filas)
    alm.escribir(RUTA_SALIDA, buf.getvalue().encode())
    ult = max((r["fecha"] for r in filas), default=None)
    print(f"{len(filas)} filas; último día con dato en GEE: {ult}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
