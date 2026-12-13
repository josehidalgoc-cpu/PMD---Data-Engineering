import json

import pytest
from shapely.geometry import box, mapping

from ingesta.cartografia.preparar_cartografia import area_km2, construir, provincia_id_de
from ingesta.comun.provincias import IDS, PROVINCIAS
from ingesta.poblacion.preparar_poblacion import construir as construir_pob


def entidades(omitir=()):
    out = []
    for i, pid in enumerate(IDS):
        if pid in omitir:
            continue
        g = box(-80 + i * 0.3, -3, -79.8 + i * 0.3, -2.8)
        out.append(({"ADM1_ES": PROVINCIAS[pid], "ADM1_PCODE": f"EC{pid}"}, mapping(g)))
    out.append(({"ADM1_ES": "Zona no delimitada", "ADM1_PCODE": "EC90"}, mapping(box(0, 0, 1, 1))))
    return out


def test_pcode_y_nombre():
    assert provincia_id_de({"ADM1_PCODE": "EC09"}) == "09"
    assert provincia_id_de({"ADM1_ES": "Santo Domingo de los Tsáchilas"}) == "23"


def test_24_provincias_excluye_zona_no_delimitada_y_ids_con_cero():
    fc, areas = construir(entidades())
    assert [f["properties"]["provincia_id"] for f in fc["features"]] == IDS and len(areas) == 24
    assert "90" not in areas and fc["features"][0]["properties"]["provincia_id"] == "01"
    assert areas["01"] == pytest.approx(area_km2(box(-80, -3, -79.8, -2.8)))


def test_falla_si_falta_una_provincia():
    with pytest.raises(SystemExit):
        construir(entidades(omitir=("20",)))


def test_poblacion_no_se_inventa():
    areas = {i: 1000.0 for i in IDS}
    filas = [{"provincia_id": i, "poblacion": "", "anio_referencia": "2022", "fuente": "x"} for i in IDS]
    with pytest.raises(SystemExit):
        construir_pob(filas, areas)
    filas[8]["poblacion"] = "4391923"
    for f in filas:
        f["poblacion"] = f["poblacion"] or "1000"
    out = construir_pob(filas, areas)
    assert out[8]["densidad_poblacional"] == pytest.approx(4391.923) and len(out) == 24
