"""Extrae de las gacetas del MSP la tabla de casos ACUMULADOS por provincia (PyMuPDF; pdfplumber no unía letras sin ancho en las gacetas 2025-2026).

Qué hay realmente en las gacetas (verificado con ETV_Gaceta_45 de 2026 y Eventos_Zoo SE 01-25):
  * La tabla provincial trae acumulados: "SE 1-43" + "SE-44" + "Total" (dengue) o
    "SE 01-24" + "SE 25" + "Total" (zoonóticas). La columna "Total casos" es la de más a la derecha
    entre las cifras ENTERAS (las tasas llevan decimales).
  * La serie semanal provincial NO viene como tabla: se obtiene diferenciando acumulados de
    gacetas consecutivas (construir_serie_semanal.py).
  * Las filas se reconstruyen por coordenadas (las celdas se extraen en orden de columnas, no de filas).

Validación: la suma de provincias debe coincidir con el total nacional impreso (fila "Total" o frase
"se han notificado N casos"). Si no coincide, la gaceta queda `revisar` y NO entra a la serie.

Uso:
  python -m ingesta.msp.extraer_tablas --tipo vectores [--debug]
Salida: /raw/msp/tablas_extraidas/acumulados_<tipo>.csv  (+ filas crudas con --debug)
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import re
import sys
from dataclasses import dataclass, field
from datetime import date

import pymupdf

from ingesta.comun.almacen import Almacen
from ingesta.comun.provincias import buscar_id

INT_ES = re.compile(r"^\d{1,3}(\.\d{3})+$|^\d+$")      # 9.528 | 23   (punto = miles)
INT_EN = re.compile(r"^\d{1,3}(,\d{3})+$|^\d+$")       # 1,920 | 23   (coma = miles)
ENFERMEDAD = {"vectores": "dengue", "zoonoticas": "leptospirosis"}
CLAVE_PAGINA = {"vectores": "DENGUE", "zoonoticas": "LEPTOSPIR"}
TOLERANCIAS = (4.0, 7.0, 5.0, 6.0, 3.0)   # puntos; orden = de más a menos exitosa en las gacetas reales
MIN_PROV = {"vectores": 15, "zoonoticas": 2}


def a_entero(tok: str, tipo: str) -> int | None:
    pat = INT_ES if tipo == "vectores" else INT_EN
    return int(re.sub(r"[.,]", "", tok)) if pat.match(tok) else None


@dataclass
class Fila:
    provincia_id: str | None
    es_total: bool
    texto: str
    enteros: list[int]
    x_enteros: list[float]


@dataclass
class Tabla:
    pagina: int
    filas: list[Fila] = field(default_factory=list)
    texto_pagina: str = ""


def agrupar_lineas(page, tol: float = 4.0):
    words = [{"text": w[4], "x0": w[0], "x1": w[2], "top": (w[1] + w[3]) / 2} for w in page.get_text("words")]
    lineas: list[dict] = []
    for w in sorted(words, key=lambda w: (w["top"], w["x0"])):
        if lineas and abs(w["top"] - lineas[-1]["top"]) <= tol:
            lineas[-1]["w"].append(w)
        else:
            lineas.append({"top": w["top"], "w": [w]})
    for l in lineas:
        l["w"].sort(key=lambda w: w["x0"])
    return lineas


def unir_numeros_huerfanos(lineas: list[dict], tol: float = 6.0) -> list[dict]:
    """Nombre partido en dos renglones ('SANTO DOMINGO DE' / 'LOS TSACHILAS') con la cifra en un renglón propio
    entre ambos: la línea sólo-números se une a la anterior si está a menos de `tol` puntos."""
    out: list[dict] = []
    for l in lineas:
        solo_num = all(re.fullmatch(r"[\d.,]+", w["text"]) for w in l["w"])
        if out and solo_num and l["top"] - out[-1]["top"] <= tol:
            out[-1] = {"top": out[-1]["top"], "w": sorted(out[-1]["w"] + l["w"], key=lambda w: w["x0"])}
        else:
            out.append(l)
    return out


def segmentos_por_hueco(words: list[dict], hueco: float) -> list[list[dict]]:
    """Parte una línea sólo por huecos horizontales mayores que `hueco`."""
    out: list[list[dict]] = []
    for w in words:
        if out and w["x0"] - out[-1][-1]["x1"] <= hueco:
            out[-1].append(w)
        else:
            out.append([w])
    return out


def _inicia_fila(words: list[dict], i: int) -> bool:
    """True si en la palabra i empieza un nombre de provincia o 'Total'."""
    if words[i]["text"].upper() == "TOTAL":
        return True
    toks = [w["text"] for w in words[i:i + 5]]
    return any(not any(c.isdigit() for c in " ".join(toks[:n])) and buscar_id(" ".join(toks[:n]))
               for n in range(len(toks), 0, -1))


def segmentos(words: list[dict], hueco: float = 150.0) -> list[list[dict]]:
    """Parte una línea (tablas/mapas lado a lado) en segmentos: uno nuevo en cada nombre de provincia o 'Total'
    (salvo que continúe el nombre anterior) o tras un hueco horizontal mayor que `hueco`."""
    out: list[list[dict]] = []
    for i, w in enumerate(words):
        sigue_nombre = out and not any(c.isdigit() for c in out[-1][-1]["text"])
        tiene_numeros = out and any(any(c.isdigit() for c in x["text"]) for x in out[-1])
        # un nombre de provincia sin cifras aún "espera" sus columnas aunque estén lejos (tablas anchas)
        nuevo = (not out or (tiene_numeros and w["x0"] - out[-1][-1]["x1"] > hueco)
                 or (not sigue_nombre and _inicia_fila(words, i)))
        if nuevo:
            out.append([w])
        else:
            out[-1].append(w)
    return out


def parsear_linea(words: list[dict], tipo: str) -> Fila | None:
    toks = [w["text"] for w in words]
    if not toks:
        return None
    es_total = toks[0].upper() == "TOTAL"
    pid = None
    if not es_total:
        for n in (4, 3, 2, 1):
            cand = " ".join(toks[:n])
            if not any(c.isdigit() for c in cand):
                pid = buscar_id(cand) or pid
                if pid:
                    break
        if pid is None:
            return None
    ent, xs = [], []
    for w in words:
        v = a_entero(w["text"], tipo)
        if v is not None:
            ent.append(v)
            xs.append(round((w["x0"] + w["x1"]) / 2, 1))
    return Fila(pid, es_total, " ".join(toks), ent, xs)


def localizar_tabla(pdf, tipo: str, tol: float = 4.0) -> Tabla | None:
    """Página candidata = menciona la enfermedad, tiene filas por provincia y (preferido) la cabecera
    'SE 1-n ... SE n+1'. Gana la que tenga cabecera y más provincias distintas."""
    mejor: tuple[tuple[bool, int], Tabla] | None = None
    for i, page in enumerate(pdf, start=1):
        texto = page.get_text()
        if CLAVE_PAGINA[tipo] not in texto.upper():
            continue
        # La página tiene tablas/mapas lado a lado: cada línea se corta en segmentos (dos estrategias) y se prueba
        # cada columna candidata; gana la que cuadra con el total nacional/fila Total.
        lineas = unir_numeros_huerfanos(agrupar_lineas(page, tol))
        total_txt = meta_texto(texto)["total_nacional"]
        for corte in (segmentos, lambda w: segmentos_por_hueco(w, 90.0)):
          cand: list[tuple[float, Fila]] = []
          for l in lineas:
            for seg in corte(l["w"]):
                f = parsear_linea(seg, tipo)
                if f and (f.es_total or len(f.enteros) >= (2 if tipo == "vectores" else 1)):
                    cand.append((seg[0]["x0"], f))
          cols = sorted({round(x / 10) * 10 for x, f in cand if f.provincia_id})
          # una columna, o dos (tabla provincial partida en dos bloques lado a lado)
          for sel in [(c,) for c in cols] + [(a, b) for k, a in enumerate(cols) for b in cols[k + 1:]]:
              t = Tabla(i, texto_pagina=texto)
              vistos: set[str] = set()
              for x, f in cand:
                  # la fila Total suele ir sangrada: se admite más lejos de la columna de provincias
                  if all(abs(x - c) > (80 if f.es_total else 10) for c in sel) or (f.provincia_id and f.provincia_id in vistos):
                      continue
                  if f.provincia_id:
                      vistos.add(f.provincia_id)
                  t.filas.append(f)
              nprov = len(vistos)
              if nprov < MIN_PROV[tipo]:
                  continue
              cuadra = validar(t, tipo, total_txt)[0] == "ok"
              puntaje = (cuadra, _ultima_semana(texto) is not None, nprov)
              if mejor is None or puntaje > mejor[0]:
                  mejor = (puntaje, t)
    return mejor[1] if mejor else None


def _ultima_semana(texto: str) -> int | None:
    """Cabecera de columnas 'SE 1 - 43 ... SE - 44' / 'SE 01-24 ... SE 25' -> semana final del acumulado."""
    for m in re.finditer(r"SE\s*0?1\s*-\s*(\d{1,2})\b", texto):
        n = int(m.group(1))
        if re.search(rf"\bSE\s*-\s*{n + 1}\b|\bSE\s+{n + 1}\b", texto[m.end():m.end() + 600]):
            return n + 1
    return None


def meta_texto(texto_tabla: str, texto_doc: str | None = None) -> dict:
    """Año, SE del título, fecha de corte (de todo el documento) y semana final / total nacional (de la página)."""
    doc = texto_doc if texto_doc is not None else texto_tabla
    out: dict = {"anio": None, "se_titulo": None, "ultima_semana": _ultima_semana(texto_tabla),
                 "fecha_corte": None, "total_nacional": None}
    m = re.search(r"\(corte\s+(\d{1,2})/(\d{1,2})/(\d{4})\)", doc)
    if m:
        out["fecha_corte"] = date(int(m.group(3)), int(m.group(2)), int(m.group(1))).isoformat()
    # 'DENGUE.Ecuador,SE01-40/2020' (título de la tabla, formato 2020) manda sobre otras menciones de año
    m = (re.search(r"SE\s*0?1\s*-\s*\d{1,2}\s*/\s*(20\d{2})", texto_tabla)
         or re.search(r"\bsemana\s+\d{1,2}\s+de\s+(20\d{2})", doc, re.I)        # 'semana 2 de 2026' (2025+)
         or re.search(r"Semana\s+Epidemiol[oó]gica\s+SE\s*\d{1,2},?\s+(20\d{2})", doc, re.I)) or re.search(r"Ecuador\s+a[ñn]o\s+(\d{4})", doc, re.I) or re.search(r"\b(20\d{2})\s+SE\s+0?1-\d{1,2}\b", doc)
    if m:
        out["anio"] = int(m.group(1))
    m = re.search(r"Semana\s+Epidemiol[oó]gica\s*\(SE\)\s*(\d{1,2})", doc, re.I) or re.search(r"\bSE\s+0?1-(\d{1,2})\b", doc)
    if m:
        out["se_titulo"] = int(m.group(1))
    # total nacional del año en curso: "hasta la SE 43 se han notificado 35 521 casos" (miles con punto o espacio).
    # Se ignora "En el año 2024 ... 61.400" (otro año).
    pat = r"hasta la SE\s*\d+(?:\s*de\s*\d{4})?,?\s*(?:se\s+)?(?:han\s+notificado|notifican)\s+(?:un total de\s+)?(\d{1,3}(?:[\.\s]\d{3})*)\s+casos"
    for txt in (texto_tabla, doc):
        m = re.search(pat, txt, re.I)
        if m:
            out["total_nacional"] = int(re.sub(r"[^\d]", "", m.group(1)))
            break
    return out


def validar(t: Tabla, tipo: str, total_texto: int | None) -> tuple[str, dict[str, int | None]]:
    """Devuelve (estado, acumulado por provincia). Para zoonóticas, ausente = 0 sólo si la suma cuadra."""
    acum: dict[str, int | None] = {}
    # columna "Total": la x de la última cifra de la fila Total; en cada fila se toma la cifra en esa columna
    # (evita cifras de mapas/tablas vecinas pegadas al final de la fila)
    x_tot = next((f.x_enteros[-1] for f in t.filas if f.es_total and f.x_enteros), None)
    provs = [f for f in t.filas if f.provincia_id and f.x_enteros]
    if provs:
        # columna Total = la más a la derecha presente en >=60% de las filas de provincia (los números de mapas
        # vecinos aparecen en pocas filas); manda sobre la fila Total si ésta trae cifras de otra tabla
        cuenta: dict[int, int] = {}
        for f in provs:
            for x in {round(x / 5) * 5 for x in f.x_enteros}:
                cuenta[x] = cuenta.get(x, 0) + 1
        comunes = [x for x, n in cuenta.items() if n >= 0.6 * len(provs)]
        # Digit width moves word centres across 5pt bins. A printed Total that
        # aligns with >=60% of province rows is stronger evidence than those bins.
        aligned = sum(any(abs(x - x_tot) <= 15 for x in f.x_enteros) for f in provs) if x_tot is not None else 0
        if comunes and (x_tot is None or aligned < 0.6 * len(provs)):
            x_tot = float(max(comunes))
    if x_tot is not None:
        for f in t.filas:
            if f.enteros and not f.es_total:
                j = min(range(len(f.enteros)), key=lambda k: abs(f.x_enteros[k] - x_tot))
                if abs(f.x_enteros[j] - x_tot) <= 15:
                    f.enteros, f.x_enteros = f.enteros[:j + 1], f.x_enteros[:j + 1]
    for f in t.filas:
        if f.provincia_id and f.enteros:
            acum[f.provincia_id] = acum.get(f.provincia_id, 0) + f.enteros[-1] if f.provincia_id in acum else f.enteros[-1]
    suma = sum(v for v in acum.values() if v is not None)
    # total = cifra de la fila Total que cae en la columna Total (descarta títulos de mapas tipo 'Total de casos ... 54')
    totales = []
    for f in t.filas:
        if f.es_total and f.enteros:
            if x_tot is None:
                totales.append(f.enteros[-1])
                continue
            j = min(range(len(f.enteros)), key=lambda k: abs(f.x_enteros[k] - x_tot))
            if abs(f.x_enteros[j] - x_tot) <= 15:
                totales.append(f.enteros[j])
    # se descartan "totales" que en realidad son años (p. ej. 'Total 2025' de un encabezado)
    objetivos = [x for x in totales + ([total_texto] if total_texto else []) if x is not None and not 2015 <= x <= 2030]
    if not objetivos:
        return "sin_total_para_validar", acum
    return ("ok" if suma in objetivos else f"revisar_suma_{suma}_vs_{objetivos}"), acum


def anio_se_desde_url(url: str) -> tuple[int | None, int | None]:
    """Año epidemiológico y semana (fin del acumulado) desde la URL, cuando el texto no los trae.
    Casos observados: Leptospira-SE-26.pdf, ZOONOTICAS-06_2020.pdf, Gaceta-Leptospira-4.pdf,
    Eventos_Zoo_DNVE-SE-01-29_2025.pdf (=SE 29), Eventos_Zoo_DNVE-SE-01-53_2025.pdf subido en 2026/01 (=2025 SE 53),
    Eventos_Zoo_DNVE-SE-02-52_2026.pdf subido en 2026/01 (=2026 SE 2), ..._v2025.3_v2026.1.pdf (versión, se ignora)."""
    m = re.search(r"/uploads/(\d{4})/(\d{2})/([^/]+)$", url)
    if not m:
        return None, None
    anio_sub, mes_sub = int(m.group(1)), int(m.group(2))
    nombre = re.sub(r"_v\d{4}\.\d+", "", m.group(3).rsplit(".", 1)[0])
    anio_nom = next((int(a) for a in re.findall(r"(?<!\d)(20[12]\d)(?!\d)", nombre)), None)
    sin_anio = re.sub(r"(?<!\d)20[12]\d(?!\d)", " ", nombre)
    # '71', '101', '161' = SE 7/10/16 con el sufijo '1' de archivo repetido de WordPress
    nums = [n // 10 if n > 53 and n % 10 == 1 and 1 <= n // 10 <= 53 else n
            for n in (int(x) for x in re.findall(r"(?<!\d)(\d{1,3})(?!\d)", sin_anio))]
    if not nums:
        return anio_nom or anio_sub, None
    se = nums[0]
    if len(nums) >= 2 and nums[0] == 1:           # rango 'SE-01-NN'
        b = nums[1]
        if b < 50 or (anio_nom and anio_nom < anio_sub):
            se = b
    anio = anio_nom or anio_sub
    if not anio_nom and mes_sub <= 2 and se >= 45:  # gaceta de fin de año publicada en enero/febrero
        anio -= 1
    return anio, se if 1 <= se <= 53 else None


def procesar_pdf(contenido: bytes, tipo: str, reg: dict, debug: bool = False):
    with pymupdf.open(stream=contenido, filetype="pdf") as pdf:
        # Cada diseño de gaceta agrupa renglones distinto: se prueban varias tolerancias verticales y se queda
        # la primera tabla que cuadra con el total (si ninguna cuadra, la de la tolerancia por defecto).
        texto_doc = "\n".join(p.get_text() for p in pdf)
        t = None
        for tol in TOLERANCIAS:
            cand = localizar_tabla(pdf, tipo, tol)
            if cand is None:
                continue
            t = t or cand
            if validar(cand, tipo, meta_texto(cand.texto_pagina, texto_doc)["total_nacional"])[0] == "ok":
                t = cand
                break
        if t is None:
            return [{"estado": "tabla_no_encontrada", **reg}], []
        meta = meta_texto(t.texto_pagina, texto_doc)
        anio_u, se_u = anio_se_desde_url(reg.get("url") or "")
        meta["origen_anio_se"] = "texto" if meta["anio"] and meta["ultima_semana"] else "nombre_archivo"
        meta["anio"] = meta["anio"] or anio_u
        meta["ultima_semana"] = meta["ultima_semana"] or se_u
        estado, acum = validar(t, tipo, meta["total_nacional"])
        completa = estado == "ok"
        filas = []
        provs = set(acum)
        if tipo == "zoonoticas" and completa:       # pivot sólo con provincias con casos: ausentes = 0
            from ingesta.comun.provincias import IDS
            provs = set(IDS)
        for pid in sorted(provs):
            filas.append({
                "tipo": tipo, "enfermedad": ENFERMEDAD[tipo], "anio": meta["anio"], "se_titulo": meta["se_titulo"],
                "ultima_semana": meta["ultima_semana"], "provincia_id": pid,
                "acumulado_casos": acum.get(pid, 0 if completa else None), "estado": estado,
                "fecha_corte_gaceta": meta["fecha_corte"], "pagina": t.pagina,
                "url": reg.get("url"), "sha256": reg.get("sha256"), "last_modified": reg.get("last_modified"),
                "descargado_en": reg.get("descargado_en"),
            })
        crudas = [{"url": reg.get("url"), "pagina": t.pagina, "provincia_id": f.provincia_id, "total": f.es_total,
                   "texto": f.texto, "enteros": json.dumps(f.enteros), "x": json.dumps(f.x_enteros)}
                  for f in t.filas] if debug else []
        return filas, crudas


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
    ap.add_argument("--tipo", choices=["vectores", "zoonoticas"], required=True)
    ap.add_argument("--debug", action="store_true", help="guarda también las filas crudas con coordenadas x")
    a = ap.parse_args(argv)
    alm = Almacen()
    manifiesto = [json.loads(l) for l in alm.leer("/raw/msp/manifest_descargas.jsonl").decode().splitlines() if l.strip()]
    todas, crudas = [], []
    for reg in (r for r in manifiesto if r["tipo"] == a.tipo):
        f, c = procesar_pdf(alm.leer(reg["ruta"]), a.tipo, reg, a.debug)
        todas += f
        crudas += c
    escribir_csv(alm, f"/raw/msp/tablas_extraidas/acumulados_{a.tipo}.csv", todas)
    if a.debug:
        escribir_csv(alm, f"/raw/msp/tablas_extraidas/filas_crudas_{a.tipo}.csv", crudas)
    ok = sum(1 for f in todas if f.get("estado") == "ok")
    print(f"filas: {len(todas)}  (validadas ok: {ok})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
