"""Extrae la serie SEMANAL de dengue por provincia desde los gráficos vectoriales de las gacetas ETV.

Hallazgo (verificado 2026-12-13 con ETV_Gaceta_48 de 2026): las páginas 3-5 traen un gráfico por provincia
"Casos de dengue en <PROVINCIA>, histórico desde el año 2021 hasta el año 2026 por semana epidemiológica"
(22 provincias; faltan Carchi y Tungurahua). Los gráficos son VECTORIALES: cada año es una polilínea cuyo
vértice i está en la semana i. El eje Y no tiene marcas, pero la serie del año en curso lleva etiquetas de
datos (texto) encima de cada punto. Método:

  1. Eje X: fila de números 1..53 (o 2,4,..) bajo el gráfico -> ajuste lineal x -> semana epidemiológica.
  2. Leyenda: cada año tiene un cuadrito del mismo color que su línea -> color -> año.
  3. Calibración: se emparejan las etiquetas con los vértices de la serie etiquetada y se ajusta
     casos = a + b*y (escala lineal, la misma para todas las líneas del gráfico). Ajuste robusto.
  4. Cada vértice de cada año -> casos = round(a + b*y). La distancia al entero más cercano es un control de
     calidad: si la lectura es exacta, todos los valores salen enteros (en la SE48/2026 el error fue 0.000).

Esto ES extracción del PDF del MSP (coordenadas del propio documento), no digitalización de una imagen.

Uso:
  python -m ingesta.msp.extraer_graficos_dengue                # todas las gacetas 'vectores' del manifiesto
  python -m ingesta.msp.extraer_graficos_dengue --pdf ruta.pdf  # un archivo local (depuración)
Salida: /raw/msp/tablas_extraidas/dengue_graficos.csv  y  dengue_graficos_calibracion.csv
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import re
import sys
from collections import defaultdict
from dataclasses import dataclass

import pymupdf

from ingesta.comun.almacen import Almacen
from ingesta.comun.calendario_epi import semanas_en_anio
from ingesta.comun.provincias import buscar_id

RE_TITULO = re.compile(r"Casos de dengue en\s+(.+?)\s*,\s*hist[oó]rico", re.I | re.S)
RE_ENTERO = re.compile(r"^\d{1,3}(\.\d{3})+$|^\d+$")
TOL_COLOR = 0.02
SALIDA = "/raw/msp/tablas_extraidas/dengue_graficos.csv"
SALIDA_CAL = "/raw/msp/tablas_extraidas/dengue_graficos_calibracion.csv"


@dataclass
class Grafico:
    provincia_id: str | None
    provincia_texto: str
    y0: float               # borde superior (título)
    y_eje: float            # fila del eje X
    x_min: float
    x_max: float
    se_m: float             # semana = se_m * x + se_c
    se_c: float
    paso_x: float           # px entre semanas consecutivas


def _entero(t: str) -> int | None:
    return int(t.replace(".", "")) if RE_ENTERO.match(t) else None


def _color(c) -> tuple | None:
    return tuple(round(v, 3) for v in c) if c else None


def _mismo_color(a, b) -> bool:
    return a is not None and b is not None and len(a) == len(b) and all(abs(x - y) <= TOL_COLOR for x, y in zip(a, b))


def _ajuste(xs: list[float], ys: list[float]) -> tuple[float, float]:
    n = len(xs)
    mx, my = sum(xs) / n, sum(ys) / n
    sxx = sum((x - mx) ** 2 for x in xs)
    b = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sxx
    return b, my - b * mx


def ejes_x(words) -> list[tuple[float, float, float, float, float, float]]:
    """Filas de números en progresión (1..53 o 2,4,..). Devuelve (y, x_min, x_max, m, c, paso_x)."""
    filas: dict[int, list] = defaultdict(list)
    for w in words:
        v = _entero(w[4])
        if v is not None and v <= 53:
            filas[round(w[1] / 2)].append((((w[0] + w[2]) / 2), v, w[1]))
    out = []
    for fila in filas.values():
        fila.sort()
        vals = [v for _, v, _ in fila]
        if len(fila) >= 20 and vals[0] <= 2 and all(b > a for a, b in zip(vals, vals[1:])):
            m, c = _ajuste([x for x, _, _ in fila], vals)
            out.append((sum(y for *_, y in fila) / len(fila), fila[0][0], fila[-1][0], m, c, 1 / m))
    return sorted(out)


def titulos(page) -> list[tuple[float, float, str, float]]:
    """(y0, y1, nombre_provincia, x0) de cada título de gráfico."""
    out = []
    for b in page.get_text("blocks"):
        m = RE_TITULO.search(b[4].replace("\n", " "))
        if m:
            out.append((b[1], b[3], re.sub(r"\s+", " ", m.group(1)).strip(), b[0]))
    return sorted(out)


def localizar_graficos(page) -> list[Grafico]:
    words = page.get_text("words")
    tits = titulos(page)
    graficos = []
    for y, x0, x1, m, c, paso in ejes_x(words):
        # título encima del eje y alineado a la izquierda del mismo gráfico (hay gráficos lado a lado)
        previos = [t for t in tits if t[1] <= y and x0 - 60 <= t[3] <= x0 + (x1 - x0) / 2]
        if not previos:
            continue
        y0, _, nombre, _ = previos[-1]
        pid = buscar_id(nombre) or buscar_id(nombre.split(" y ")[0])
        graficos.append(Grafico(pid, nombre, y0, y, x0 - paso, x1 + paso, m, c, paso))
    return graficos


def _vertices(dr) -> list[tuple[float, float]]:
    pts: list[tuple[float, float]] = []
    for it in dr["items"]:
        if it[0] == "l":
            a, b = it[1], it[2]
        elif it[0] == "c":
            a, b = it[1], it[4]          # extremos de la Bézier = puntos de datos (los de control se ignoran)
        else:
            continue
        if not pts or (abs(pts[-1][0] - a.x) > 0.01 or abs(pts[-1][1] - a.y) > 0.01):
            pts.append((a.x, a.y))
        pts.append((b.x, b.y))
    return pts


def series_y_leyenda(page, g: Grafico, words):
    """Polilíneas por color dentro del gráfico y mapa color -> año desde la leyenda."""
    series: dict[tuple, list[tuple[float, float]]] = defaultdict(list)
    muestras = []        # pequeños elementos de leyenda (rect/segmento) con su color
    for dr in page.get_drawings():
        r = dr["rect"]
        if r.y0 < g.y0 - 2 or r.y1 > g.y_eje + 2 or r.x0 < g.x_min - 20 or r.x1 > g.x_max + 40:
            continue
        col, fill = _color(dr.get("color")), _color(dr.get("fill"))
        if r.width < 25 and r.height < 15 and not _mismo_color(fill, (1.0, 1.0, 1.0)):
            muestras.append((r, fill or col))
        if col and not fill and (dr.get("width") or 0) >= 1.2:
            pts = _vertices(dr)
            if len(pts) >= 5:
                series[col] += pts
    leyenda = {}
    for w in words:
        if not (g.y0 - 2 <= w[1] <= g.y_eje) or not re.fullmatch(r"20[1-3]\d", w[4]):
            continue
        cy = (w[1] + w[3]) / 2
        cand = [(w[0] - r.x1, col) for r, col in muestras
                if col and abs((r.y0 + r.y1) / 2 - cy) <= 5 and -2 <= w[0] - r.x1 <= 12]
        if cand:
            leyenda[int(w[4])] = min(cand)[1]
    anio_de = {}
    for col in series:
        for anio, lc in leyenda.items():
            if _mismo_color(col, lc):
                anio_de[col] = anio
    return series, anio_de


def calibrar(series, g: Grafico, words, anio_de):
    """Ajuste casos = a + b*y con las etiquetas de datos. Devuelve (a, b, n_inliers, err_max, anio_etiquetado)."""
    etiquetas = []
    for w in words:
        v = _entero(w[4])
        if v is None or not (g.y0 < w[1] < g.y_eje - 4) or not (g.x_min <= w[0] <= g.x_max):
            continue
        if 2015 <= v <= 2030 and re.fullmatch(r"20\d\d", w[4]):
            continue
        etiquetas.append(((w[0] + w[2]) / 2, (w[1] + w[3]) / 2, v))
    mejor = None
    for col, pts in series.items():
        pares = []
        for cx, cy, v in etiquetas:
            cerca = [p for p in pts if abs(p[0] - cx) <= g.paso_x * 0.45]
            if cerca:
                p = min(cerca, key=lambda p: abs(p[1] - cy))
                if abs(p[1] - cy) <= 25:
                    pares.append((p[1], v))
        if len(pares) < 5:
            continue
        # Theil-Sen (medianas): inmune a etiquetas fusionadas ("279314") o mal emparejadas; luego MCO con inliers
        pend = sorted((v2 - v1) / (y2 - y1) for i, (y1, v1) in enumerate(pares) for y2, v2 in pares[i + 1:]
                      if abs(y2 - y1) > 0.5)
        if not pend:
            continue
        b = pend[len(pend) // 2]
        a = sorted(v - b * y for y, v in pares)[len(pares) // 2]
        sel = [(y, v) for y, v in pares if abs(v - (a + b * y)) <= 0.5]
        if len(sel) < 5:
            continue
        b, a = _ajuste([y for y, _ in sel], [v for _, v in sel])
        err = max(abs(v - (a + b * y)) for y, v in sel)
        cand = (len(sel), -err, a, b, col)
        if b < 0 and (mejor is None or cand[:2] > mejor[:2]):
            mejor = cand
    if mejor is None:
        return None
    n, nerr, a, b, col = mejor
    return a, b, n, -nerr, col


def paleta_comun(graficos: list[tuple]) -> dict[tuple, int]:
    """Color -> año por votación entre gráficos cuya leyenda casó con >= 4 series (misma gaceta, misma paleta)."""
    votos: dict[tuple, dict[int, int]] = defaultdict(lambda: defaultdict(int))
    for *_, series, anio_de in graficos:
        if len(anio_de) >= 4:
            for col, anio in anio_de.items():
                votos[col][anio] += 1
    pal = {}
    for col, v in votos.items():
        anio, n = max(v.items(), key=lambda kv: kv[1])
        if n >= 2 and n >= 0.8 * sum(v.values()):
            pal[col] = anio
    return pal


def emitir(page_num: int, g: Grafico, series, anio_de, c, meta: dict, paleta: dict) -> tuple[list[dict], dict]:
    fuente_leyenda = "propia"
    if len(anio_de) < 4:                      # sin leyenda propia fiable -> paleta de la gaceta
        anio_de = {col: anio for col in series for pc, anio in paleta.items() if _mismo_color(col, pc)}
        fuente_leyenda = "paleta_gaceta"
    base = {"provincia_id": g.provincia_id, "provincia_texto": g.provincia_texto, "pagina": page_num, **meta}
    if c is None:
        return [], {**base, "estado": "sin_calibracion", "n_etiquetas": 0, "err_max": None,
                    "leyenda": fuente_leyenda, "anios": json.dumps(sorted(anio_de.values()))}
    a, b, n, err, col_etiquetada = c
    # la serie con etiquetas de datos es la del año de la gaceta (año en curso)
    if meta.get("gaceta_anio"):
        anio_de = {k: v for k, v in anio_de.items() if v != meta["gaceta_anio"]}
        anio_de[col_etiquetada] = meta["gaceta_anio"]
    estado = "ok" if err <= 0.05 and n >= 10 and g.provincia_id else "revisar"
    cal = {**base, "estado": estado, "n_etiquetas": n, "err_max": round(err, 4),
           "leyenda": fuente_leyenda, "anios": json.dumps(sorted(anio_de.values()))}
    filas = []
    if True:
        for col, pts in series.items():
            anio = anio_de.get(col)
            if anio is None:
                continue
            por_se: dict[int, float] = {}
            for x, y in pts:
                se = round(g.se_m * x + g.se_c)
                por_se.setdefault(se, a + b * y)
            n_sem = semanas_en_anio(anio)
            for se, v in sorted(por_se.items()):
                casos = round(v)
                flag = []
                if abs(v - casos) > 0.15:
                    flag.append("lectura_no_entera")
                if casos < 0:
                    flag.append("negativo")
                if not 1 <= se <= n_sem:
                    flag.append("semana_fuera_de_calendario")
                filas.append({**base, "enfermedad": "dengue", "anio": anio, "semana_epidemiologica": se,
                              "casos": max(casos, 0), "valor_leido": round(v, 3), "flag": ";".join(flag),
                              "estado_grafico": estado, "leyenda": fuente_leyenda, "metodo": "grafico_vectorial"})
    return filas, cal


def meta_gaceta(doc) -> dict:
    texto = doc[0].get_text()
    m = re.search(r"Semana\s+Epidemiol[oó]gica\s*\(SE\)\s*(\d{1,2})", texto, re.I)
    y = re.search(r"Ecuador\s+a[ñn]o\s+(20\d\d)", " ".join(p.get_text() for p in doc), re.I)
    return {"gaceta_se": int(m.group(1)) if m else None, "gaceta_anio": int(y.group(1)) if y else None}


def procesar_pdf(contenido: bytes, reg: dict) -> tuple[list[dict], list[dict]]:
    doc = pymupdf.open(stream=contenido, filetype="pdf")
    meta = {**meta_gaceta(doc), "url": reg.get("url"), "sha256": reg.get("sha256"),
            "last_modified": reg.get("last_modified"), "descargado_en": reg.get("descargado_en")}
    graficos = []
    for i, page in enumerate(doc, start=1):
        if "dengue en" not in page.get_text().lower():
            continue
        words = page.get_text("words")
        for g in localizar_graficos(page):
            series, anio_de = series_y_leyenda(page, g, words)
            graficos.append((i, g, calibrar(series, g, words, anio_de), series, anio_de))
    paleta = paleta_comun(graficos)
    filas, cal = [], []
    for i, g, c, series, anio_de in graficos:
        f, k = emitir(i, g, series, anio_de, c, meta, paleta)
        filas += f
        cal.append(k)
    return filas, cal


def escribir_csv(alm: Almacen, ruta: str, filas: list[dict]) -> None:
    if not filas:
        return
    cols = list(dict.fromkeys(k for f in filas for k in f))
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=cols)
    w.writeheader()
    w.writerows(filas)
    alm.escribir(ruta, buf.getvalue().encode("utf-8"))


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--pdf", help="archivo PDF local (depuración); si se omite, usa el manifiesto de descargas")
    a = ap.parse_args(argv)
    alm = Almacen()
    if a.pdf:
        regs = [({"url": a.pdf}, open(a.pdf, "rb").read())]
    else:
        manif = [json.loads(l) for l in alm.leer("/raw/msp/manifest_descargas.jsonl").decode().splitlines() if l.strip()]
        regs = [(r, alm.leer(r["ruta"])) for r in manif if r["tipo"] == "vectores"]
    filas, cal = [], []
    for reg, contenido in regs:
        f, c = procesar_pdf(contenido, reg)
        filas += f
        cal += c
    escribir_csv(alm, SALIDA, filas)
    escribir_csv(alm, SALIDA_CAL, cal)
    ok = sum(1 for c in cal if c["estado"] == "ok")
    print(f"graficos: {len(cal)} (calibrados ok: {ok}); puntos: {len(filas)}")
    for c in cal:
        print(f"  p{c['pagina']:>2} {c['provincia_id'] or '??'} {c['provincia_texto'][:28]:28} {c['estado']:16} "
              f"etiquetas={c['n_etiquetas']:>3} err={c['err_max']} {c['leyenda']:13} anios={c['anios']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
