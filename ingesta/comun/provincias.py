"""Catálogo oficial de las 24 provincias (códigos DPA del INEC) y normalización de nombres.

Los códigos son strings de dos caracteres (se conservan los ceros iniciales).
"""
from __future__ import annotations

import re
import unicodedata

PROVINCIAS: dict[str, str] = {
    "01": "Azuay", "02": "Bolívar", "03": "Cañar", "04": "Carchi",
    "05": "Cotopaxi", "06": "Chimborazo", "07": "El Oro", "08": "Esmeraldas",
    "09": "Guayas", "10": "Imbabura", "11": "Loja", "12": "Los Ríos",
    "13": "Manabí", "14": "Morona Santiago", "15": "Napo", "16": "Pastaza",
    "17": "Pichincha", "18": "Tungurahua", "19": "Zamora Chinchipe",
    "20": "Galápagos", "21": "Sucumbíos", "22": "Orellana",
    "23": "Santo Domingo de los Tsáchilas", "24": "Santa Elena",
}


def normalizar(texto: str) -> str:
    """Mayúsculas, sin tildes, sin puntuación ni espacios repetidos."""
    t = unicodedata.normalize("NFKD", str(texto))
    t = "".join(c for c in t if not unicodedata.combining(c))
    t = re.sub(r"[^A-Za-z0-9 ]+", " ", t.upper())
    return re.sub(r"\s+", " ", t).strip()


_ALIAS = {
    "SANTO DOMINGO": "23", "STO DOMINGO": "23", "SANTO DOMINGO DE LOS TSACHILAS": "23",
    "SANTO DOMINGO DE LOS": "23", "SANTO DOMIN": "23", "TSACHILAS": "23",
    "ZAMORA": "19", "ZAMORA CHINC": "19", "MORONA": "14", "MORONA SANTI": "14",
    "ELORO": "07", "GALAPAGOS": "20", "ARCHIPIELAGO DE GALAPAGOS": "20",
}
_POR_NOMBRE = {normalizar(n): c for c, n in PROVINCIAS.items()}
_POR_NOMBRE.update(_ALIAS)


def buscar_id(texto: str) -> str | None:
    """Devuelve el provincia_id para un nombre (con variantes del MSP) o None."""
    return _POR_NOMBRE.get(normalizar(texto))


def nombre_oficial(provincia_id: str) -> str:
    return PROVINCIAS[provincia_id]


IDS = sorted(PROVINCIAS)
