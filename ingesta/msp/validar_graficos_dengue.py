"""Valida la serie de dengue extraída de los gráficos contra las tablas de CIERRE de año.

Para cada (provincia, año): suma semanal del gráfico vs. acumulado anual de la tabla provincial de la gaceta de
cierre (última semana del año, extraída por extraer_tablas.py). La gaceta de la que salen los gráficos es
posterior, así que incluye notificaciones tardías: se tolera una diferencia pequeña (revisiones del MSP).

  ok        : |dif| <= max(TOL_ABS, TOL_REL * total_tabla)
  revisar   : diferencia mayor (serie mal asignada de año/color, o revisión grande) -> NO se usa
  sin_tabla : no hay tabla de cierre validada para ese año/provincia -> se usa, marcada como no validada

Entradas: /raw/msp/tablas_extraidas/dengue_graficos.csv, acumulados_vectores.csv
Salida:   /raw/msp/tablas_extraidas/dengue_graficos_validacion.csv
"""
from __future__ import annotations

import io
import sys

import pandas as pd

from ingesta.comun.almacen import Almacen
from ingesta.comun.calendario_epi import semanas_en_anio

TOL_ABS = 5
TOL_REL = 0.05
RUTA = "/raw/msp/tablas_extraidas/"


def totales_cierre(acum: pd.DataFrame) -> pd.DataFrame:
    """Acumulado anual por provincia según la gaceta de la última semana del año (tablas validadas)."""
    df = acum[(acum["estado"] == "ok") & acum["anio"].notna() & acum["ultima_semana"].notna()].copy()
    df["anio"] = df["anio"].astype(int)
    df["ultima_semana"] = df["ultima_semana"].astype(int)
    df = df[df["ultima_semana"] == df["anio"].map(semanas_en_anio)]
    df = df.sort_values("descargado_en").drop_duplicates(["provincia_id", "anio"], keep="last")
    return df[["provincia_id", "anio", "acumulado_casos", "url"]].rename(
        columns={"acumulado_casos": "total_tabla", "url": "url_tabla"})


def validar(graf: pd.DataFrame, cierre: pd.DataFrame) -> pd.DataFrame:
    g = graf[graf["estado_grafico"] == "ok"].copy()
    g["en_calendario"] = ~g["flag"].fillna("").str.contains("semana_fuera_de_calendario")
    suma = (g[g["en_calendario"]].groupby(["provincia_id", "anio"])
            .agg(total_grafico=("casos", "sum"), semanas=("casos", "size")).reset_index())
    v = suma.merge(cierre, on=["provincia_id", "anio"], how="left")
    v["semanas_esperadas"] = v["anio"].map(semanas_en_anio)
    v["diferencia"] = v["total_grafico"] - v["total_tabla"]
    tol = (v["total_tabla"] * TOL_REL).clip(lower=TOL_ABS)
    v["estado"] = "sin_tabla"
    v.loc[v["total_tabla"].notna() & (v["diferencia"].abs() <= tol), "estado"] = "ok"
    v.loc[v["total_tabla"].notna() & (v["diferencia"].abs() > tol), "estado"] = "revisar"
    v.loc[v["semanas"] < v["semanas_esperadas"] * 0.9, "estado"] += ";serie_incompleta"
    return v.sort_values(["provincia_id", "anio"])


def main() -> int:
    alm = Almacen()
    graf = pd.read_csv(io.BytesIO(alm.leer(RUTA + "dengue_graficos.csv")), dtype={"provincia_id": str})
    acum = pd.read_csv(io.BytesIO(alm.leer(RUTA + "acumulados_vectores.csv")), dtype={"provincia_id": str})
    v = validar(graf, totales_cierre(acum))
    alm.escribir(RUTA + "dengue_graficos_validacion.csv", v.to_csv(index=False).encode())
    print(v["estado"].value_counts().to_string())
    print(v.to_string(index=False, columns=["provincia_id", "anio", "semanas", "total_grafico", "total_tabla",
                                            "diferencia", "estado"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
