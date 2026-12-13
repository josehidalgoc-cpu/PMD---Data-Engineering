import json

import numpy as np
import pytest
from shapely.geometry import box

from ingesta.chirps.descargar_chirps import agregar, mascaras
from ingesta.comun.almacen import Almacen
from ingesta.openmeteo.descargar_openmeteo import diario, promedio_puntos, puntos_muestreo
from ingesta.sentinel1.gee_sentinel1_agua import fila as fila_sar


def test_almacen_local(tmp_path):
    a = Almacen(f"file://{tmp_path}")
    a.escribir("/raw/x/a.txt", b"hola")
    a.mkdirs("/models")
    assert a.leer("/raw/x/a.txt") == b"hola" and a.existe("/raw/x/a.txt") and not a.existe("/raw/y")
    assert a.listar("/raw", recursivo=True) == ["/raw/x/a.txt"] and a.listar("/nada") == []
    assert (tmp_path / "models").is_dir()
    assert a.uri_spark("/raw") == f"file://{tmp_path}/raw"


def test_almacen_webhdfs_redirect_create(monkeypatch):
    llamadas = []

    class R:
        def __init__(self, code, headers=None, url="http://nn/x", js=None, content=b""):
            self.status_code, self.headers, self.url, self._js, self.content = code, headers or {}, url, js, content

        def raise_for_status(self):
            if self.status_code >= 400:
                raise RuntimeError(self.status_code)

        def json(self):
            return self._js

    def put(url, data=None, allow_redirects=True, timeout=0):
        llamadas.append(("PUT", url, data))
        return R(307, {"Location": "http://datanode:9864/webhdfs/v1/raw/a?op=CREATE"}) if "namenode" in url else R(201)

    monkeypatch.setattr("ingesta.comun.almacen.requests.put", put)
    a = Almacen("hdfs://namenode:9000", "http://namenode:9870")
    a.escribir("/raw/a", b"datos")
    assert "op=CREATE" in llamadas[0][1] and llamadas[1][1].startswith("http://datanode:9864") and llamadas[1][2] == b"datos"


def test_chirps_promedio_espacial_y_nan():
    lats, lons = np.arange(0, 2, 0.5), np.arange(0, 2, 0.5)
    precip = np.ones((2, 4, 4)) * 10
    precip[0, 0, 0] = np.nan                               # una celda sin dato el día 0
    precip[1, :, :] = np.nan                               # día 1 sin ningún dato
    provs = {"09": box(-0.1, -0.1, 1.1, 1.1), "20": box(5, 5, 6, 6)}   # la 20 no contiene centros -> celda más cercana
    f = agregar(precip, lats, lons, ["2025-01-01", "2025-01-02"], provs)
    r = {(x["provincia_id"], x["fecha"]): x for x in f}
    assert r[("09", "2025-01-01")]["lluvia_mm"] == 10 and r[("09", "2025-01-01")]["cobertura_pct"] == 88.9
    assert r[("09", "2025-01-02")]["lluvia_mm"] is None    # NaN, no 0
    assert r[("20", "2025-01-01")]["metodo_espacial"] == "celda_mas_cercana" and r[("20", "2025-01-01")]["celdas"] == 1
    assert mascaras(lats, lons, provs)["09"][0].sum() == 9


def test_openmeteo_agregacion_diaria_minimo_horas():
    horas = [f"2025-01-01T{h:02d}:00" for h in range(24)] + [f"2025-01-02T{h:02d}:00" for h in range(10)]
    resp = {"hourly": {"time": horas, "temperature_2m": [20.0] * 24 + [30.0] * 10, "relative_humidity_2m": [80.0] * 24 + [None] * 10}}
    d = diario(resp)
    assert d["2025-01-01"] == (20.0, 80.0)
    assert d["2025-01-02"] == (None, None)                 # <20 horas válidas -> null
    assert promedio_puntos([{"x": (20.0, None)}, {"x": (22.0, 70.0)}])["x"] == (21.0, 70.0)


def test_openmeteo_puntos_dentro_del_poligono():
    g = box(-80, -3, -78, -1)
    pts = puntos_muestreo(g, 3)
    assert len(pts) >= 2 and all(g.contains(__import__("shapely.geometry", fromlist=["Point"]).Point(lo, la)) for la, lo in pts)


def test_sentinel_cobertura_insuficiente_es_null_no_cero():
    ok = fila_sar({"provincia_id": "09", "total_m2": 1000.0, "obs_m2": 900.0, "base_m2": 850.0, "agua_m2": 85.0, "n_imagenes": 2}, 2025, 2, -20, 250)
    assert ok["agua_estancada_pct"] == 10.0 and ok["cobertura_valida_pct"] == 90.0
    sin = fila_sar({"provincia_id": "09", "total_m2": 1000.0, "obs_m2": 200.0, "base_m2": 190.0, "agua_m2": 0.0, "n_imagenes": 1}, 2025, 2, -20, 250)
    assert sin["agua_estancada_pct"] is None
    vacia = fila_sar({"provincia_id": "09", "total_m2": 1000.0, "n_imagenes": 0}, 2025, 2, -20, 250)
    assert vacia["agua_estancada_pct"] is None and vacia["n_imagenes"] == 0
