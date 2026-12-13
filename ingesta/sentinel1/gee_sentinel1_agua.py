"""Sentinel-1 SAR (Google Earth Engine) -> % del área provincial con agua estancada, por semana epidemiológica.

MÉTODO (documentado para el manifiesto):
  * Colección COPERNICUS/S1_GRD, modo IW, bandas VH y VV (dB), todas las órbitas, imágenes con fecha dentro de la
    semana epidemiológica [inicio, fin] — nunca imágenes posteriores al fin de semana (sin fuga de futuro).
  * Composición: mediana de la semana + mediana focal de 30 m (reduce speckle).
  * Detección de cambio (guía UN-SPIDER): referencia = mediana VH de los 365 días previos (solo pasado).
    Agua = VH < UMBRAL_DB (-16) Y VV < UMBRAL_VV_DB (-15) Y (VH - referencia) <= DIF_DB (-3 dB).
  * Exclusiones: agua permanente (JRC Global Surface Water, ocurrencia >= 90 %), pendiente > 5° (SRTM)
    y altura sobre el drenaje > HAND_MAX_M (15 m, MERIT Hydro) para limitar sombras de radar y zonas altas.
  * Denominador: área con observación válida, no permanente y de pendiente baja ("base").
  * Cobertura válida = observado/área provincial. Si cobertura < COB_MIN % -> agua_estancada_pct = null
    (NO se rellena con 0 ni con imágenes futuras). Con una sola plataforma (Sentinel-1B inactivo desde 2021-12)
    es normal tener muchas semanas nulas en provincias con revisita de 12 días.
Requiere: `pip install earthengine-api` + `earthengine authenticate` (cuenta académica) y proyecto GEE.
Uso: python -m ingesta.sentinel1.gee_sentinel1_agua --proyecto MI_PROYECTO --desde 2019-12-29 --hasta 2026-11-14
Reanuda: si el CSV de salida existe en el almacén, omite semanas ya calculadas.
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import sys
import time
from datetime import timedelta

from ingesta.comun.almacen import Almacen
from ingesta.comun.calendario_epi import generar_calendario

UMBRAL_DB = -16.0      # VH de la semana bajo este valor (agua abierta típica < -18 dB; margen para vegetación inundada)
DIF_DB = -3.0          # caída mínima respecto a la referencia de 12 meses previos (detección de cambio)
UMBRAL_VV_DB = -15.0   # VV también bajo: separa agua de suelo seco/cosechado (VH bajo pero VV alto)
HAND_MAX_M = 15        # MERIT Hydro HAND: altura máxima sobre el drenaje
COB_MIN = 60.0
ESCALA_M = 250
RUTA_SALIDA = "/raw/sentinel1/agua_estancada_semanal.csv"
COLS = ["provincia_id", "anio", "semana_epidemiologica", "agua_estancada_pct", "cobertura_valida_pct",
        "n_imagenes", "umbral_db", "polarizacion", "escala_m", "denominador"]


def simplificar(fc_geojson: dict, tol_grados: float = 0.003) -> dict:
    from shapely.geometry import mapping, shape
    for f in fc_geojson["features"]:
        f["geometry"] = mapping(shape(f["geometry"]).simplify(tol_grados, preserve_topology=True))
    return fc_geojson


def stats_semana(ee, provs, ini, fin, umbral_db=UMBRAL_DB, escala=ESCALA_M):
    """FeatureCollection con agua_m2, base_m2, obs_m2, total_m2, n por provincia."""
    fin_excl = ee.Date(fin).advance(1, "day")
    s1 = (ee.ImageCollection("COPERNICUS/S1_GRD").filterDate(ini, fin_excl)
          .filter(ee.Filter.eq("instrumentMode", "IW"))
          .filter(ee.Filter.listContains("transmitterReceiverPolarisation", "VH"))
          .filter(ee.Filter.listContains("transmitterReceiverPolarisation", "VV"))
          .select(["VH", "VV"]))
    n = s1.size()
    vacia = ee.Image.constant([0, 0]).selfMask().rename(["VH", "VV"])
    comp = ee.Image(ee.Algorithms.If(n.gt(0), s1.median().focalMedian(30, "circle", "meters"), vacia))
    # referencia = mediana de los 12 meses ANTERIORES al inicio de la semana (sólo pasado: sin fuga de futuro)
    ref = (ee.ImageCollection("COPERNICUS/S1_GRD").filterDate(ee.Date(ini).advance(-365, "day"), ini)
           .filter(ee.Filter.eq("instrumentMode", "IW"))
           .filter(ee.Filter.listContains("transmitterReceiverPolarisation", "VH"))
           .select("VH").median().focalMedian(30, "circle", "meters"))
    obs = comp.select("VH").mask().And(ref.mask()).rename("obs")
    perm = ee.Image("JRC/GSW1_4/GlobalSurfaceWater").select("occurrence").gte(90).unmask(0)
    plano = ee.Terrain.slope(ee.Image("USGS/SRTMGL1_003")).lt(5)
    # HAND (altura sobre el drenaje más cercano) <= 15 m: donde el agua puede estancarse (descarta laderas/páramo)
    bajo = ee.Image("MERIT/Hydro/v1_0_1").select("hnd").lte(HAND_MAX_M)
    base = obs.And(perm.Not()).And(plano).And(bajo).rename("base")
    # agua nueva = señal baja Y caída fuerte respecto a la referencia (detección de cambio, UN-SPIDER)
    vh, vv = comp.select("VH"), comp.select("VV")
    agua = (vh.lt(umbral_db).And(vv.lt(UMBRAL_VV_DB)).And(vh.subtract(ref).lte(DIF_DB))
            .And(base).rename("agua"))
    pa = ee.Image.pixelArea()
    pila = ee.Image.cat([agua.multiply(pa).rename("agua_m2"), base.multiply(pa).rename("base_m2"),
                         obs.multiply(pa).rename("obs_m2"), pa.rename("total_m2")])
    res = pila.reduceRegions(collection=provs, reducer=ee.Reducer.sum(), scale=escala, tileScale=4)
    return res.map(lambda f: f.set("n_imagenes", n))


def fila(props: dict, anio: int, se: int, umbral_db: float, escala: int) -> dict:
    total, obs, base, agua = (props.get(k) or 0 for k in ("total_m2", "obs_m2", "base_m2", "agua_m2"))
    cob = 100 * obs / total if total else 0.0
    pct = round(100 * agua / base, 3) if (cob >= COB_MIN and base > 0) else None
    return {"provincia_id": props["provincia_id"], "anio": anio, "semana_epidemiologica": se,
            "agua_estancada_pct": pct, "cobertura_valida_pct": round(cob, 2), "n_imagenes": int(props.get("n_imagenes") or 0),
            "umbral_db": umbral_db, "polarizacion": "VH+VV", "escala_m": escala, "denominador": "area_observada_no_permanente_pendiente<5_hand<=15m"}


def main(argv=None) -> int:
    import ee
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--proyecto", required=True)
    ap.add_argument("--desde", required=True)
    ap.add_argument("--hasta", required=True)
    ap.add_argument("--umbral-db", type=float, default=UMBRAL_DB)
    ap.add_argument("--escala", type=int, default=ESCALA_M)
    a = ap.parse_args(argv)
    ee.Initialize(project=a.proyecto)
    alm = Almacen()
    fc = simplificar(json.loads(alm.leer("/raw/cartografia/provincias.geojson")))
    provs = ee.FeatureCollection(fc["features"])
    from datetime import date
    cal = generar_calendario(date.fromisoformat(a.desde), date.fromisoformat(a.hasta))
    previas = []
    if alm.existe(RUTA_SALIDA):
        previas = list(csv.DictReader(io.StringIO(alm.leer(RUTA_SALIDA).decode())))
    hechas = {(int(r["anio"]), int(r["semana_epidemiologica"])) for r in previas}
    filas = previas[:]
    for s in cal:
        if (s.anio, s.semana) in hechas:
            continue
        for intento in range(4):
            try:
                info = stats_semana(ee, provs, s.inicio.isoformat(), s.fin.isoformat(), a.umbral_db, a.escala).getInfo()
                break
            except Exception as e:  # cuota / timeouts de GEE
                time.sleep(20 * (intento + 1))
                if intento == 3:
                    raise
        filas += [fila(f["properties"], s.anio, s.semana, a.umbral_db, a.escala) for f in info["features"]]
        buf = io.StringIO()
        w = csv.DictWriter(buf, fieldnames=COLS)
        w.writeheader()
        w.writerows(filas)
        alm.escribir(RUTA_SALIDA, buf.getvalue().encode())   # guarda tras cada semana (reanudable)
        print(f"SE {s.anio}-{s.semana:02d} ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())
