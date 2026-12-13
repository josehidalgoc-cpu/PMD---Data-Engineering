"""Lee el Parquet histórico particionado (HDFS por WebHDFS o directorio local) sin necesitar Spark."""
from __future__ import annotations

import io
import re

import pyarrow as pa
import pyarrow.parquet as pq

from ingesta.comun.almacen import Almacen

_PART = re.compile(r"anio=(\d+)/semana_epidemiologica=(\d+)/")


def leer_historico(alm: Almacen, ruta: str = "/processed/historico-semanal") -> list[dict]:
    filas: list[dict] = []
    for f in alm.listar(ruta, recursivo=True):
        m = _PART.search(f)
        if not m or not f.endswith(".parquet"):
            continue
        t = pq.read_table(io.BytesIO(alm.leer(f)))
        for r in t.to_pylist():
            r.setdefault("anio", int(m.group(1)))
            r.setdefault("semana_epidemiologica", int(m.group(2)))
            filas.append(r)
    filas.sort(key=lambda r: (r["anio"], r["semana_epidemiologica"], r["provincia_id"]))
    return filas
