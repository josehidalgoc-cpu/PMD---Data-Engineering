"""Une las fuentes MSP en una sola serie provincia × semana epidemiológica (dengue y leptospirosis).

Fuentes (todas extraídas de las gacetas del MSP):
  * dengue 2021–2026: gráficos vectoriales por provincia (extraer_graficos_dengue.py). Si el mismo punto aparece
    en dos gacetas se usa la más reciente (datos más consolidados); validada=True sólo si ambas coinciden.
  * dengue 2020: diferencia de acumulados de las tablas semanales (construir_serie_semanal.py).
  * leptospirosis 2020–2026: diferencia de acumulados de las tablas semanales.

La salida es la grilla completa 24 provincias × semanas del calendario MSP; sin dato = casos null con su motivo
en 'flag' (nunca 0 ni valores repartidos, ver contrato de integración).

Entradas: /raw/msp/tablas_extraidas/casos_semanales.csv, dengue_graficos.csv
Salida:   /raw/msp/serie_msp_provincia_semana.csv
"""
from __future__ import annotations

import io
import sys

import pandas as pd

from ingesta.comun.almacen import Almacen
from ingesta.comun.calendario_epi import semanas_en_anio
from ingesta.comun.provincias import IDS

ANIO_INI, ANIO_FIN = 2020, 2026
PRIMER_ANIO_GRAFICOS = 2021
CLAVE = ["enfermedad", "provincia_id", "anio", "semana_epidemiologica"]
COLUMNAS = CLAVE + ["casos", "flag", "metodo", "validada", "disponible_desde", "fecha_corte_gaceta", "url_gaceta"]


def _iso_utc(lm) -> str | None:
    if not isinstance(lm, str) or not lm:
        return None
    try:
        return pd.to_datetime(lm, utc=True).strftime("%Y-%m-%dT%H:%M:%SZ")
    except (ValueError, TypeError):
        return None


def dengue_graficos(g: pd.DataFrame) -> pd.DataFrame:
    g = g[g["flag"].isna() & g["anio"].between(PRIMER_ANIO_GRAFICOS, ANIO_FIN)].copy()
    # coincidencia entre gacetas para el mismo punto -> validada
    n_vers = g.groupby(CLAVE)["casos"].agg(["nunique", "size"])
    g = g.sort_values("gaceta_anio", ascending=False).drop_duplicates(CLAVE, keep="first")
    g = g.join(n_vers, on=CLAVE)
    return pd.DataFrame({
        **{c: g[c] for c in CLAVE},
        "casos": g["casos"].astype("Int64"),
        "flag": "",
        "metodo": "grafico_vectorial",
        "validada": (g["size"] > 1) & (g["nunique"] == 1),
        "disponible_desde": g["last_modified"].map(_iso_utc),
        "fecha_corte_gaceta": None,
        "url_gaceta": g["url"],
    })


def unir(tablas: pd.DataFrame, graficos: pd.DataFrame) -> pd.DataFrame:
    tablas = tablas[~((tablas["enfermedad"] == "dengue") & (tablas["anio"] >= PRIMER_ANIO_GRAFICOS))]
    datos = pd.concat([tablas[COLUMNAS], dengue_graficos(graficos)], ignore_index=True)
    datos["flag"] = datos["flag"].fillna("")
    # semana máxima publicada del último año (no se rellenan semanas futuras)
    ult = int(datos.loc[datos["anio"] == ANIO_FIN, "semana_epidemiologica"].max())
    grilla = pd.DataFrame(
        [(e, p, a, s) for e in ("dengue", "leptospirosis") for p in IDS for a in range(ANIO_INI, ANIO_FIN + 1)
         for s in range(1, (ult if a == ANIO_FIN else semanas_en_anio(a)) + 1)], columns=CLAVE)
    out = grilla.merge(datos, on=CLAVE, how="left")
    sin = out["metodo"].isna()
    con_grafico = set(graficos["provincia_id"].astype(str))
    sin_graf = sin & (out["enfermedad"] == "dengue") & (out["anio"] >= PRIMER_ANIO_GRAFICOS) \
        & ~out["provincia_id"].isin(con_grafico)
    out.loc[sin, "flag"] = "falta_gaceta"
    out.loc[sin_graf, "flag"] = "provincia_sin_grafico"
    out["validada"] = out["validada"].fillna(False).astype(bool)
    out["casos"] = out["casos"].astype("Int64")
    return out.sort_values(CLAVE).reset_index(drop=True)


def main() -> int:
    alm = Almacen()
    rutas = {k: f"/raw/msp/tablas_extraidas/{k}.csv" for k in ("casos_semanales", "dengue_graficos")}
    faltan = [r for r in rutas.values() if not alm.existe(r)]
    if faltan:
        print(f"faltan entradas: {faltan}", file=sys.stderr)
        return 1
    leer = lambda r: pd.read_csv(io.BytesIO(alm.leer(r)), dtype={"provincia_id": str})  # noqa: E731
    out = unir(leer(rutas["casos_semanales"]), leer(rutas["dengue_graficos"]))
    alm.escribir("/raw/msp/serie_msp_provincia_semana.csv", out.to_csv(index=False).encode())
    cob = out.assign(con=out["casos"].notna()).groupby(["enfermedad", "anio"])["con"].mean().unstack().round(2)
    print(f"filas: {len(out)}; con casos: {out['casos'].notna().sum()}\ncobertura (fracción con dato):\n{cob}")
    print(out["flag"].replace("", "ok").value_counts().to_string())
    return 0


if __name__ == "__main__":
    sys.exit(main())
