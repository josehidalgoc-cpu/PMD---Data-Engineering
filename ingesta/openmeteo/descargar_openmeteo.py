"""Open-Meteo Historical Weather API (ERA5) -> temperatura media y humedad relativa media DIARIAS por provincia.

Muestreo: 1 punto por provincia (su capital; ver CAPITALES) más, opcionalmente,
`--puntos-extra N` puntos adicionales de una malla regular dentro del polígono; el valor provincial
es el promedio de los puntos. Agregación temporal: media de las 24 h locales (America/Guayaquil);
días con < 20 horas válidas -> null. Reintentos con espera ante HTTP 429.
Uso: python -m ingesta.openmeteo.descargar_openmeteo --desde 2019-12-01 --hasta 2026-11-30
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import sys
import time
from collections import defaultdict

import numpy as np
import requests
from shapely.geometry import Point, shape

from ingesta.comun.almacen import Almacen

URL = "https://archive-api.open-meteo.com/v1/archive"


# Punto principal = capital provincial (lat, lon): donde vive la población y ocurren los casos. El punto interior
# del polígono caía en páramo en provincias andino-amazónicas (p. ej. Napo ~9 °C vs Tena ~24 °C).
CAPITALES = {
    "01": (-2.900, -79.005), "02": (-1.592, -79.001), "03": (-2.739, -78.847), "04": (0.812, -77.717),
    "05": (-0.935, -78.616), "06": (-1.664, -78.654), "07": (-3.258, -79.955), "08": (0.968, -79.652),
    "09": (-2.170, -79.922), "10": (0.351, -78.122), "11": (-3.993, -79.204), "12": (-1.802, -79.534),
    "13": (-1.054, -80.454), "14": (-2.309, -78.112), "15": (-0.993, -77.813), "16": (-1.492, -78.003),
    "17": (-0.180, -78.468), "18": (-1.241, -78.627), "19": (-4.069, -78.957), "20": (-0.902, -89.610),
    "21": (0.085, -76.883), "22": (-0.466, -76.987), "23": (-0.254, -79.172), "24": (-2.226, -80.858),
}


def puntos_muestreo(geom, extra: int, pid: str | None = None) -> list[tuple[float, float]]:
    if pid in CAPITALES:
        pts = [CAPITALES[pid]]
    else:
        p = geom.representative_point()
        pts = [(p.y, p.x)]
    if extra > 0:
        minx, miny, maxx, maxy = geom.bounds
        n = int(np.ceil(np.sqrt(extra * 6)))
        for lat in np.linspace(miny, maxy, n + 2)[1:-1]:
            for lon in np.linspace(minx, maxx, n + 2)[1:-1]:
                if geom.contains(Point(lon, lat)) and len(pts) <= extra:
                    pts.append((float(lat), float(lon)))
    return pts


def pedir(lat: float, lon: float, ini: str, fin: str, reintentos: int = 6) -> dict:
    params = {"latitude": lat, "longitude": lon, "start_date": ini, "end_date": fin,
              "hourly": "temperature_2m,relative_humidity_2m", "timezone": "America/Guayaquil"}
    for k in range(reintentos):
        r = requests.get(URL, params=params, timeout=120)
        if r.status_code == 429:
            time.sleep(15 * (k + 1))
            continue
        r.raise_for_status()
        return r.json()
    raise RuntimeError("Open-Meteo: límite de uso excedido; reintentar más tarde")


def diario(resp: dict, min_horas: int = 20) -> dict[str, tuple[float | None, float | None]]:
    h = resp["hourly"]
    acc: dict[str, tuple[list, list]] = defaultdict(lambda: ([], []))
    for t, ta, hr in zip(h["time"], h["temperature_2m"], h["relative_humidity_2m"]):
        if ta is not None:
            acc[t[:10]][0].append(ta)
        if hr is not None:
            acc[t[:10]][1].append(hr)
    return {d: (round(float(np.mean(a)), 3) if len(a) >= min_horas else None,
                round(float(np.mean(b)), 3) if len(b) >= min_horas else None) for d, (a, b) in acc.items()}


def promedio_puntos(series: list[dict]) -> dict[str, tuple[float | None, float | None]]:
    out = {}
    for d in set().union(*series):
        t = [s[d][0] for s in series if d in s and s[d][0] is not None]
        hr = [s[d][1] for s in series if d in s and s[d][1] is not None]
        out[d] = (round(float(np.mean(t)), 3) if t else None, round(float(np.mean(hr)), 3) if hr else None)
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--desde", required=True)
    ap.add_argument("--hasta", required=True)
    ap.add_argument("--puntos-extra", type=int, default=0)
    ap.add_argument("--pausa", type=float, default=1.0)
    a = ap.parse_args(argv)
    alm = Almacen()
    fc = json.loads(alm.leer("/raw/cartografia/provincias.geojson"))
    filas = []
    for f in fc["features"]:
        pid, g = f["properties"]["provincia_id"], shape(f["geometry"])
        pts = puntos_muestreo(g, a.puntos_extra, pid)
        for y in range(int(a.desde[:4]), int(a.hasta[:4]) + 1):
            ini, fin = max(a.desde, f"{y}-01-01"), min(a.hasta, f"{y}-12-31")
            series = []
            for lat, lon in pts:
                series.append(diario(pedir(lat, lon, ini, fin)))
                time.sleep(a.pausa)
            for d, (t, hr) in sorted(promedio_puntos(series).items()):
                filas.append({"provincia_id": pid, "fecha": d, "temperatura_media_c": t, "humedad_media_pct": hr,
                              "n_puntos": len(pts), "fuente": "Open-Meteo/ERA5"})
        print(f"Open-Meteo {pid}: ok")
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=list(filas[0]))
    w.writeheader()
    w.writerows(filas)
    alm.escribir("/raw/openmeteo/clima_diario_provincia.csv", buf.getvalue().encode())
    return 0


if __name__ == "__main__":
    sys.exit(main())
