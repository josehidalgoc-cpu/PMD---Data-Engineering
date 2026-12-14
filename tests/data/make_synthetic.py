"""Datos SINTÉTICOS para probar la tubería (NO son datos reales ni evidencia de desempeño).

Genera en un directorio local las mismas tablas de entrada que producen los módulos de ingesta bajo
`<raiz>/raw/...`, con huecos intencionales (semanas sin casos, días sin lluvia, agua nula), cambio de año
y picos de brote, para que los tests y Justin puedan trabajar sin esperar los datos reales.
"""
from __future__ import annotations

import csv
import json
import math
import random
from datetime import date, timedelta
from pathlib import Path

from ingesta.comun.calendario_epi import generar_calendario
from ingesta.comun.provincias import IDS, PROVINCIAS


def _csv(ruta: Path, filas: list[dict]) -> None:
    ruta.parent.mkdir(parents=True, exist_ok=True)
    with open(ruta, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(filas[0]))
        w.writeheader()
        w.writerows(filas)


def crear_raw(raiz: Path, desde: date, hasta: date, semilla: int = 7) -> dict:
    rnd = random.Random(semilla)
    semanas = generar_calendario(desde, hasta)
    info = {"huecos": {}}

    casos = []
    for s in semanas:
        for pid in IDS:
            base = 3 + (int(pid) % 7) * 4
            pico = 40 if (pid in ("09", "13") and s.semana in range(8, 16)) else 0   # brotes sintéticos
            for enf, escala in (("dengue", 1.0), ("leptospirosis", 0.15)):
                if rnd.random() < 0.04:                       # hueco: sin dato publicado
                    casos.append({"enfermedad": enf, "provincia_id": pid, "anio": s.anio,
                                  "semana_epidemiologica": s.semana, "casos": "", "flag": "falta_gaceta", "disponible_desde": ""})
                    continue
                casos.append({"enfermedad": enf, "provincia_id": pid, "anio": s.anio, "semana_epidemiologica": s.semana,
                              "casos": max(0, int(rnd.gauss((base + pico) * escala, 2))), "flag": "", "disponible_desde": ""})
    # un caso negativo inválido para comprobar que pasa a null
    casos[10]["casos"] = -5
    info["caso_negativo"] = (casos[10]["provincia_id"], casos[10]["anio"], casos[10]["semana_epidemiologica"], casos[10]["enfermedad"])
    _csv(raiz / "raw/msp/tablas_extraidas/casos_semanales.csv", casos)
    _csv(raiz / "raw/msp/serie_msp_provincia_semana.csv", casos)

    chirps, om = [], []
    d = semanas[0].inicio - timedelta(days=7)
    while d <= semanas[-1].fin + timedelta(days=7):
        for pid in IDS:
            est = 8 + 6 * math.sin(2 * math.pi * d.timetuple().tm_yday / 365)
            ll = max(0.0, rnd.gauss(est, 5))
            chirps.append({"provincia_id": pid, "fecha": d.isoformat(), "lluvia_mm": f"{ll:.3f}", "celdas": 10, "cobertura_pct": 100})
            om.append({"provincia_id": pid, "fecha": d.isoformat(), "temperatura_media_c": f"{rnd.gauss(25, 2):.2f}",
                       "humedad_media_pct": f"{min(100, max(0, rnd.gauss(80, 6))):.2f}"})
        d += timedelta(days=1)
    # hueco: provincia 20 sin lluvia un día de la 3ª semana -> lluvia semanal nula; provincia 08 con 3 días sin clima
    sem3 = semanas[2]
    info["huecos"]["lluvia_null"] = ("20", sem3.anio, sem3.semana)
    chirps = [r for r in chirps if not (r["provincia_id"] == "20" and r["fecha"] == (sem3.inicio + timedelta(days=2)).isoformat())]
    info["huecos"]["clima_null"] = ("08", sem3.anio, sem3.semana)
    om = [r for r in om if not (r["provincia_id"] == "08" and sem3.inicio <= date.fromisoformat(r["fecha"]) <= sem3.inicio + timedelta(days=2))]
    _csv(raiz / "raw/chirps/lluvia_diaria_provincia.csv", chirps)
    _csv(raiz / "raw/openmeteo/clima_diario_provincia.csv", om)

    agua = []
    for s in semanas:
        for pid in IDS:
            nulo = rnd.random() < 0.35                          # cobertura SAR insuficiente
            agua.append({"provincia_id": pid, "anio": s.anio, "semana_epidemiologica": s.semana,
                         "agua_estancada_pct": "" if nulo else f"{min(100, abs(rnd.gauss(4, 3))):.3f}",
                         "cobertura_valida_pct": 80, "n_imagenes": 1})
    _csv(raiz / "raw/sentinel1/agua_estancada_semanal.csv", agua)

    pob = [{"provincia_id": pid, "poblacion": 100000 + int(pid) * 50000, "anio_referencia": 2022,
            "area_km2": 1000.0 + int(pid) * 100.0, "densidad_poblacional": round((100000 + int(pid) * 50000) / (1000.0 + int(pid) * 100.0), 4),
            "fuente_poblacion": "SINTETICO", "fuente_area": "SINTETICO"} for pid in IDS]
    _csv(raiz / "raw/poblacion/poblacion_provincias.csv", pob)
    info["n_semanas"] = len(semanas)
    info["primera"], info["ultima"] = (semanas[0].anio, semanas[0].semana), (semanas[-1].anio, semanas[-1].semana)
    return info


if __name__ == "__main__":
    import sys
    destino = Path(sys.argv[1])
    print(json.dumps(crear_raw(destino, date(2024, 12, 1), date(2025, 3, 15)), default=str))
