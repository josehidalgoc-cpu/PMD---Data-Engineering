"""CHIRPS diario -> lluvia diaria promedio por provincia (mm).

Fuente: NOAA ERDDAP `chirps20GlobalDailyP05` (0,05°). Se baja un NetCDF por año sólo sobre el recuadro de
Ecuador (incl. Galápagos) y se promedian las celdas cuyo centro cae dentro de cada provincia
(si ninguna celda cae dentro, se usa la celda más cercana al punto representativo y se anota).
Se registran celdas usadas y cobertura (% de celdas con dato). Sin dato -> NaN (no se rellena con 0).
Uso: python -m ingesta.chirps.descargar_chirps --desde 2019-12-01 --hasta 2026-11-30
Requisitos: xarray + netCDF4 (o h5netcdf), shapely>=2.
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import sys
import tempfile

import numpy as np
import requests
import shapely
from shapely.geometry import shape

from ingesta.comun.almacen import Almacen

ERDDAP = "https://coastwatch.pfeg.noaa.gov/erddap/griddap/chirps20GlobalDailyP05.nc"
BBOX = dict(lat=(-5.1, 1.7), lon=(-92.3, -75.1))   # Ecuador continental + Galápagos


def url_anio(ini: str, fin: str, lon360: bool = False) -> str:
    lo, hi = BBOX["lon"]
    if lon360:
        lo, hi = lo + 360, hi + 360
    la0, la1 = BBOX["lat"]
    return f"{ERDDAP}?precip[({ini}):1:({fin})][({la0}):1:({la1})][({lo}):1:({hi})]"


def mascaras(lats: np.ndarray, lons: np.ndarray, provincias: dict[str, shapely.Geometry]):
    """{pid: (mascara booleana lat×lon, usa_vecino)}"""
    lon2, lat2 = np.meshgrid(lons, lats)
    out = {}
    for pid, g in provincias.items():
        m = shapely.contains_xy(g, lon2, lat2)
        vecino = False
        if not m.any():
            p = g.representative_point()
            d = (lat2 - p.y) ** 2 + (lon2 - p.x) ** 2
            m = d == d.min()
            vecino = True
        out[pid] = (m, vecino)
    return out


def agregar(precip, lats, lons, tiempos, provincias) -> list[dict]:
    """precip: array (tiempo, lat, lon) en mm/día. Devuelve filas diarias por provincia."""
    ms = mascaras(lats, lons, provincias)
    filas = []
    for pid, (m, vecino) in ms.items():
        celdas = int(m.sum())
        sub = precip[:, m]                                 # (tiempo, celdas)
        validas = np.isfinite(sub) & (sub >= 0)
        n_ok = validas.sum(axis=1)
        media = np.where(n_ok > 0, np.where(validas, sub, 0).sum(axis=1) / np.maximum(n_ok, 1), np.nan)
        for t, v, n in zip(tiempos, media, n_ok):
            filas.append({"provincia_id": pid, "fecha": str(t)[:10],
                          "lluvia_mm": None if np.isnan(v) else round(float(v), 3),
                          "celdas": celdas, "cobertura_pct": round(100 * n / celdas, 1),
                          "metodo_espacial": "celda_mas_cercana" if vecino else "promedio_centros_celda"})
    return filas


def main(argv=None) -> int:
    import xarray as xr
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--desde", required=True)
    ap.add_argument("--hasta", required=True)
    a = ap.parse_args(argv)
    alm = Almacen()
    fc = json.loads(alm.leer("/raw/cartografia/provincias.geojson"))
    provs = {f["properties"]["provincia_id"]: shape(f["geometry"]) for f in fc["features"]}
    ini_y, fin_y = int(a.desde[:4]), int(a.hasta[:4])
    filas = []
    for y in range(ini_y, fin_y + 1):
        ini = max(a.desde, f"{y}-01-01")
        fin = min(a.hasta, f"{y}-12-31")
        for lon360 in (False, True):
            r = requests.get(url_anio(ini, fin, lon360), timeout=900)
            if r.status_code == 200:
                break
        r.raise_for_status()
        with tempfile.NamedTemporaryFile(suffix=".nc") as tmp:
            tmp.write(r.content)
            tmp.flush()
            ds = xr.open_dataset(tmp.name)
            lons = ds["longitude"].values
            lons = np.where(lons > 180, lons - 360, lons)
            filas += agregar(ds["precip"].values, ds["latitude"].values, lons, ds["time"].values, provs)
        print(f"CHIRPS {y}: ok")
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=list(filas[0]))
    w.writeheader()
    w.writerows(filas)
    alm.escribir("/raw/chirps/lluvia_diaria_provincia.csv", buf.getvalue().encode())
    return 0


if __name__ == "__main__":
    sys.exit(main())
