"""Convierte los acumulados por provincia de gacetas sucesivas en casos NUEVOS por semana.

Regla del contrato: incrementos sólo si las series son comparables; no se reparten totales.
  casos(w) = acumulado(w) - acumulado(w-1)  (misma enfermedad, provincia y año epidemiológico)
  * w = 1: casos(1) = acumulado(1)
  * Falta la gaceta de w-1 (o de w)             -> casos = null, flag `falta_gaceta`
  * Diferencia negativa (revisión a la baja)    -> casos = null, flag `revision_negativa`
  * Gaceta con estado != ok (suma no cuadra)    -> no se usa
`disponible_desde` = cabecera HTTP Last-Modified de la gaceta de w (aproximación de publicación;
si no existe queda null: no se inventa).
Salida: /raw/msp/tablas_extraidas/casos_semanales.csv
"""
from __future__ import annotations

import io
import sys
from datetime import timezone
from email.utils import parsedate_to_datetime

import pandas as pd

from ingesta.comun.almacen import Almacen


def _iso_utc(lm) -> str | None:
    if not isinstance(lm, str) or not lm:
        return None
    try:
        return parsedate_to_datetime(lm).astimezone(timezone.utc).isoformat(timespec="seconds")
    except (TypeError, ValueError):
        return None


def construir(acum: pd.DataFrame) -> pd.DataFrame:
    # 'ok' = suma provincial cuadra con el total impreso; 'sin_total_para_validar' = la gaceta no imprime total:
    # se usa, pero la semana queda marcada validada=False (transparencia en el manifiesto/informe)
    usables = acum["estado"].isin(["ok", "sin_total_para_validar"])
    df = acum[usables & acum["ultima_semana"].notna() & acum["anio"].notna() & acum["acumulado_casos"].notna()].copy()
    if df.empty:
        return pd.DataFrame(columns=['enfermedad', 'provincia_id', 'anio', 'semana_epidemiologica',
                                     'casos', 'flag', 'metodo', 'acumulado_casos', 'validada',
                                     'disponible_desde', 'fecha_corte_gaceta', 'url_gaceta'])
    if 'url' not in df:
        raise ValueError('Los acumulados utilizables requieren URL de procedencia')
    df["anio"] = df["anio"].astype(int)
    df["ultima_semana"] = df["ultima_semana"].astype(int)
    df["acumulado_casos"] = pd.to_numeric(df["acumulado_casos"])
    df["validada"] = df["estado"] == "ok"
    # Gacetas de inicio de año (2025+) ponen lado a lado el cierre del año anterior y la semana actual; si se leyó
    # la tabla del año anterior, su total nacional supera al de una gaceta posterior del mismo año (imposible en un
    # acumulado). Esas gacetas se descartan: la semana queda null (falta_gaceta), nunca se inventa.
    tot = df.groupby(["enfermedad", "anio", "ultima_semana", "url"])["acumulado_casos"].sum().reset_index()
    malas = set()
    for (enf, anio), g in tot.groupby(["enfermedad", "anio"]):
        g = g.sort_values("ultima_semana")
        for _, r in g[g["ultima_semana"] <= 4].iterrows():
            posteriores = g[g["ultima_semana"].between(r["ultima_semana"] + 1, r["ultima_semana"] + 8)]["acumulado_casos"]
            if len(posteriores) and r["acumulado_casos"] > 1.5 * posteriores.max():
                malas.add(r["url"])
    if malas:
        print(f"descartadas (tabla del año anterior): {len(malas)}")
    df = df[~df["url"].isin(malas)]
    # una versión por (enf, prov, año, semana): preferir validada; luego la primera descargada (vintage más temprano)
    df = (df.sort_values(["validada", "descargado_en"], ascending=[False, True])
          .drop_duplicates(["enfermedad", "provincia_id", "anio", "ultima_semana"], keep="first"))
    filas = []
    for (enf, pid, anio), g in df.groupby(["enfermedad", "provincia_id", "anio"]):
        por_sem = g.set_index("ultima_semana")
        for w, r in por_sem.iterrows():
            casos, flag = None, ""
            if w == 1:
                casos = r["acumulado_casos"]
            elif (w - 1) in por_sem.index:
                d = r["acumulado_casos"] - por_sem.loc[w - 1, "acumulado_casos"]
                casos, flag = (d, "") if d >= 0 else (None, "revision_negativa")
                # si la gaceta anterior bajó respecto a la previa (acumulado mal leído o revisado), la diferencia
                # contra ella contaría casos dos veces: null en vez de un valor inflado
                if (flag == "" and (w - 2) in por_sem.index
                        and por_sem.loc[w - 1, "acumulado_casos"] < por_sem.loc[w - 2, "acumulado_casos"]):
                    casos, flag = None, "tras_revision_negativa"
            else:
                flag = "falta_gaceta"
            filas.append({
                "enfermedad": enf, "provincia_id": pid, "anio": anio, "semana_epidemiologica": int(w),
                "casos": None if casos is None or pd.isna(casos) else int(casos), "flag": flag,
                "metodo": "diferencia_acumulados", "acumulado_casos": int(r["acumulado_casos"]),
                "validada": bool(r["validada"] and (w == 1 or ((w - 1) in por_sem.index
                                                                and por_sem.loc[w - 1, "validada"]))),
                "disponible_desde": _iso_utc(r.get("last_modified")),
                "fecha_corte_gaceta": r.get("fecha_corte_gaceta"), "url_gaceta": r.get("url"),
            })
    return pd.DataFrame(filas)


def main() -> int:
    alm = Almacen()
    partes = []
    for tipo in ("vectores", "zoonoticas"):
        ruta = f"/raw/msp/tablas_extraidas/acumulados_{tipo}.csv"
        if alm.existe(ruta):
            partes.append(pd.read_csv(io.BytesIO(alm.leer(ruta)), dtype={"provincia_id": str}))
    if not partes:
        print("no hay acumulados; ejecuta primero extraer_tablas", file=sys.stderr)
        return 1
    out = construir(pd.concat(partes, ignore_index=True))
    alm.escribir("/raw/msp/tablas_extraidas/casos_semanales.csv", out.to_csv(index=False).encode())
    print(f"semanas-provincia: {len(out)}; con casos: {out['casos'].notna().sum()}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
