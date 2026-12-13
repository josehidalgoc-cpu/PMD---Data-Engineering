"""Produce /raw/cartografia/provincias.geojson (24 provincias, WGS84, IDs INEC) y áreas en km².

Entrada: shapefile o GeoJSON de límites provinciales (HDX "ecu_admbnda_adm1_inec_*.shp" o INEC).
  * El ID sale del código PCODE ("EC09" -> "09") o, si no existe, del nombre normalizado.
  * Se excluyen zonas no delimitadas (códigos 90, 91, 92) y se exige exactamente 24 provincias.
  * El área se calcula geodésicamente (WGS84) para la densidad poblacional.
Uso: python -m ingesta.cartografia.preparar_cartografia --entrada ruta/ecu_adm1.shp [--salida-local dir]
"""
from __future__ import annotations

import argparse
import json
import re
import sys

from pyproj import Geod
from shapely.geometry import mapping, shape

from ingesta.comun.almacen import Almacen
from ingesta.comun.provincias import IDS, PROVINCIAS, buscar_id

GEOD = Geod(ellps="WGS84")


def leer_entidades(ruta: str) -> list[tuple[dict, dict]]:
    if ruta.lower().endswith((".geojson", ".json")):
        fc = json.load(open(ruta, encoding="utf-8"))
        return [(f["properties"], f["geometry"]) for f in fc["features"]]
    import shapefile  # pyshp
    r = shapefile.Reader(ruta, encoding="utf-8")
    campos = [f[0] for f in r.fields[1:]]
    return [(dict(zip(campos, rec)), sh.__geo_interface__) for rec, sh in zip(r.records(), r.shapes())]


def provincia_id_de(props: dict) -> str | None:
    for k, v in props.items():                      # HDX COD-AB: adm1_srcid = "EC09" (código INEC)
        if k.lower().endswith("srcid") and k.lower().startswith("adm1") and isinstance(v, str):
            m = re.fullmatch(r"EC(\d{2})", v.strip())
            if m:
                return m.group(1)
    for k, v in props.items():
        if "PCODE" in k.upper() and isinstance(v, str):
            m = re.search(r"(\d{2})$", v)
            if m:
                return m.group(1)
    for k, v in props.items():
        if isinstance(v, str) and any(t in k.upper() for t in ("ADM1_ES", "DPA_DESPRO", "PROVINCIA", "NAME", "NOMBRE")):
            pid = buscar_id(v)
            if pid:
                return pid
    return None


def area_km2(geom) -> float:
    return abs(GEOD.geometry_area_perimeter(geom)[0]) / 1e6


def construir(entidades: list[tuple[dict, dict]]) -> tuple[dict, dict[str, float]]:
    feats, areas = {}, {}
    for props, geom in entidades:
        pid = provincia_id_de(props)
        if pid not in PROVINCIAS:      # excluye zonas no delimitadas y desconocidos
            continue
        g = shape(geom)
        if not g.is_valid:
            g = g.buffer(0)
        feats[pid] = {"type": "Feature", "geometry": mapping(g),
                      "properties": {"provincia_id": pid, "provincia": PROVINCIAS[pid]}}
        areas[pid] = round(area_km2(g), 3)
    faltan = sorted(set(IDS) - set(feats))
    if faltan:
        raise SystemExit(f"Faltan provincias en la cartografía: {faltan}")
    fc = {"type": "FeatureCollection", "name": "provincias_ecuador",
          "features": [feats[i] for i in IDS]}
    return fc, areas


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--entrada", required=True)
    a = ap.parse_args(argv)
    fc, areas = construir(leer_entidades(a.entrada))
    alm = Almacen()
    alm.escribir("/raw/cartografia/provincias.geojson", json.dumps(fc, ensure_ascii=False).encode("utf-8"))
    alm.escribir("/raw/cartografia/areas_km2.json", json.dumps(areas, indent=1).encode())
    print(f"24 provincias escritas; área total {sum(areas.values()):,.0f} km²")
    return 0


if __name__ == "__main__":
    sys.exit(main())
