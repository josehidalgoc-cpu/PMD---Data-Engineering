"""Calendario epidemiológico (semanas domingo–sábado).

Regla (MMWR/OPS, usada por el MSP): la SE 1 es la semana domingo–sábado que contiene el
4 de enero (equivale a "la primera semana con al menos 4 días en el año nuevo").

Verificación contra las fuentes (no son datos inventados):
  * Ejemplo del contrato: SE 2 de 2025 = 2025-01-05..2025-01-11  -> SE 1 de 2025 inicia 2024-12-29.
  * Gaceta ETV SE 45 de 2026 dice "corte 14/11/2026": SE 45 de 2026 = 2026-11-08..2026-11-14.
Ambos se comprueban en tests/data/test_calendario.py. Antes de producir datos reales, validar
además contra las fechas impresas en las gacetas (ver `verificar_contra_corte`).
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta


def inicio_se1(anio: int) -> date:
    ene4 = date(anio, 1, 4)
    # weekday(): lunes=0 ... domingo=6 -> días desde el domingo anterior (o el mismo día)
    return ene4 - timedelta(days=(ene4.weekday() + 1) % 7)


def semanas_en_anio(anio: int) -> int:
    return (inicio_se1(anio + 1) - inicio_se1(anio)).days // 7


def inicio_semana(anio: int, semana: int) -> date:
    if not 1 <= semana <= semanas_en_anio(anio):
        raise ValueError(f"SE {semana} inválida para {anio} (tiene {semanas_en_anio(anio)})")
    return inicio_se1(anio) + timedelta(weeks=semana - 1)


def fin_semana(anio: int, semana: int) -> date:
    return inicio_semana(anio, semana) + timedelta(days=6)


def fecha_a_semana(d: date) -> tuple[int, int]:
    """(anio_epidemiologico, semana) de una fecha."""
    for y in (d.year + 1, d.year, d.year - 1):
        if d >= inicio_se1(y):
            return y, (d - inicio_se1(y)).days // 7 + 1
    raise ValueError(d)  # inalcanzable


@dataclass(frozen=True)
class Semana:
    anio: int
    semana: int
    inicio: date
    fin: date


def generar_calendario(desde: date, hasta: date) -> list[Semana]:
    """Semanas completas cuyo fin <= `hasta` (nunca semanas futuras/incompletas)."""
    y, w = fecha_a_semana(desde)
    out: list[Semana] = []
    while True:
        ini = inicio_semana(y, w)
        fin = ini + timedelta(days=6)
        if fin > hasta:
            break
        if fin >= desde:
            out.append(Semana(y, w, ini, fin))
        w += 1
        if w > semanas_en_anio(y):
            y, w = y + 1, 1
    return out


def semana_anterior(anio: int, semana: int, k: int = 1) -> tuple[int, int]:
    """Semana k pasos atrás cruzando correctamente el cambio de año."""
    ini = inicio_semana(anio, semana) - timedelta(weeks=k)
    return fecha_a_semana(ini)


def verificar_contra_corte(anio: int, semana: int, fecha_corte: date) -> bool:
    """True si la fecha de corte impresa en una gaceta cae en el último día de esa SE."""
    return fin_semana(anio, semana) == fecha_corte
