"""Descarga gacetas del MSP (vectores/dengue y zoonóticas/leptospirosis) a /raw/msp/pdf.

Los nombres de archivo y el mes de la carpeta wp-content/uploads/AAAA/MM/ cambian con los años
(ver README). Hay tres estrategias, combinables:
  1. --indice URL      : rastrea páginas HTML del MSP y toma todos los enlaces .pdf (la más fiable).
  2. --urls-file F.txt : lista manual de URLs (una por línea).
  3. --sondear         : prueba patrones conocidos x meses (HEAD) para semanas concretas.
Cada descarga se registra en /raw/msp/manifest_descargas.jsonl con URL, sha256, Last-Modified y
fecha de descarga (evidencia de "fecha de corte" y disponibilidad).

Índices conocidos: la sección del MSP "Dirección de Vigilancia Epidemiológica > Gacetas Vectoriales AAAA"
(2024: https://www.salud.gob.ec/?p=89229). Cada año tiene su propia página; busca las demás en el menú del sitio.
Ejemplos:
  python -m ingesta.msp.descargar_gacetas --indice https://www.salud.gob.ec/<pagina-gacetas>/ --tipo vectores
  python -m ingesta.msp.descargar_gacetas --sondear --tipo vectores --anio 2026 --semanas 1-47
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
import time
from datetime import datetime, timezone
from urllib.parse import urljoin

import requests

from ingesta.comun.almacen import Almacen
from ingesta.comun.calendario_epi import fin_semana

BASE = "https://www.salud.gob.ec/wp-content/uploads"
UA = {"User-Agent": "proyecto-alerta-temprana/1.0 (uso academico)"}
MANIFEST = "/raw/msp/manifest_descargas.jsonl"


def patrones(tipo: str, anio: int, se: int) -> list[str]:
    """Nombres de archivo observados (ver enunciado y gacetas 2026). Ampliar con --patron si cambian."""
    if tipo == "vectores":
        if anio == 2020:
            return [f"DENGUE-SE_{se}_2020_GACETA.pdf", f"DENGUE-SE_{se:02d}_2020_GACETA.pdf"]
        if anio == 2025:   # 3 familias de nombre observadas en 2025 (ver README); sufijos "-1" y "_" aparecen en reediciones
            b = ["Enfermedades-Trasmitidas-por-Vectores-DNVE-SE-{n}", "Eventos-Vectoriales_CT_-DNVE-SE-{n}",
                 "Enfermedades-Vectoriales-DNVE-SE-{n}"]
            return [f"{x.format(n=n)}{suf}.pdf" for x in b for n in (f"{se:02d}", str(se)) for suf in ("", "-1", "_")]
        if anio == 2026:
            return [f"ETV_Gaceta_{se}.pdf", f"ETV_Gaceta_{se}_.pdf", f"ETV_Gaceta_{se}-1.pdf"]
        if anio == 2024:   # observados: GACETA-ENF-VECTORIALES-SE-5-2024.pdf, ...-SE-32-2024-1.pdf, y desde ~SE 49 Enfermedades-Transmitidas-por-Vectores-SE-49.pdf
            return [f"GACETA-ENF-VECTORIALES-SE-{se}-2024.pdf", f"GACETA-ENF-VECTORIALES-SE-{se}-2024-1.pdf",
                    f"Enfermedades-Transmitidas-por-Vectores-SE-{se}.pdf"]
        return [f"ETV_Gaceta_{se}.pdf", f"DENGUE-SE_{se}_{anio}_GACETA.pdf"]  # 2021-2023: sin verificar, usar --indice
    # zoonóticas: acumulado SE 01..n (ej. Eventos_Zoo_DNVE-SE-01-25_2025.pdf = SE 1-25 de 2025)
    return [f"Eventos_Zoo_DNVE-SE-01-{se:02d}_{anio}.pdf", f"Eventos_Zoo_DNVE-SE-01-{se:02d}-{str(anio)[2:]}_{anio}.pdf"]


def urls_candidatas(tipo: str, anio: int, se: int, extra: list[str] | None = None) -> list[str]:
    mes0 = fin_semana(anio, se).month
    meses = sorted({m for m in (mes0, mes0 + 1, mes0 + 2) if m <= 12} | ({mes0 - 1} if mes0 > 1 else set()))
    nombres = patrones(tipo, anio, se) + [p.format(anio=anio, se=se, se2=f"{se:02d}") for p in (extra or [])]
    return [f"{BASE}/{anio}/{m:02d}/{n}" for m in meses for n in nombres]


def rastrear_indice(url: str) -> list[str]:
    html = requests.get(url, headers=UA, timeout=60).text
    return sorted({urljoin(url, h) for h in re.findall(r'href=["\']([^"\']+\.pdf)["\']', html, flags=re.I)})


def es_gaceta(url: str, tipo: str) -> bool:
    n = url.lower()
    if tipo == "vectores":
        return any(k in n for k in ("etv", "vectores", "vectorial", "dengue"))
    return any(k in n for k in ("zoo", "lepto"))


def inferir_anio_se(url: str, tipo: str) -> tuple[int | None, int | None]:
    """Sólo una pista (el valor definitivo se toma del contenido del PDF al extraer)."""
    n = url.rsplit("/", 1)[-1]
    m_anio = re.search(r"/uploads/(\d{4})/", url)
    anio = int(m_anio.group(1)) if m_anio else None
    if tipo == "vectores":
        m = re.search(r"(?:Gaceta_|SE[-_])(\d{1,2})", n)
    else:
        m = re.search(r"SE-0?1-(\d{1,2})", n)
    return anio, (int(m.group(1)) if m else None)


def descargar(alm: Almacen, url: str, tipo: str, pausa: float = 0.5) -> dict | None:
    r = requests.get(url, headers=UA, timeout=120)
    if r.status_code != 200 or "pdf" not in r.headers.get("Content-Type", "").lower() and not r.content.startswith(b"%PDF"):
        return None
    sha = hashlib.sha256(r.content).hexdigest()
    nombre = url.split("/uploads/", 1)[-1].replace("/", "__")
    ruta = f"/raw/msp/pdf/{tipo}/{nombre}"
    alm.escribir(ruta, r.content)
    reg = {
        "tipo": tipo, "url": url, "ruta": ruta, "sha256": sha, "bytes": len(r.content),
        "last_modified": r.headers.get("Last-Modified"),
        "descargado_en": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    time.sleep(pausa)
    return reg


def registrar(alm: Almacen, regs: list[dict]) -> None:
    previo = alm.leer(MANIFEST).decode() if alm.existe(MANIFEST) else ""
    vistos = {json.loads(l)["sha256"] for l in previo.splitlines() if l.strip()}
    nuevas = [json.dumps(r, ensure_ascii=False) for r in regs if r["sha256"] not in vistos]
    if nuevas:
        alm.escribir(MANIFEST, (previo.rstrip("\n") + "\n" if previo else "").encode() + ("\n".join(nuevas) + "\n").encode())


def rango(txt: str) -> list[int]:
    a, _, b = txt.partition("-")
    return list(range(int(a), int(b or a) + 1))


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--tipo", choices=["vectores", "zoonoticas"], required=True)
    ap.add_argument("--indice", nargs="*", default=[])
    ap.add_argument("--urls-file")
    ap.add_argument("--sondear", action="store_true")
    ap.add_argument("--anio", type=int, nargs="*")
    ap.add_argument("--semanas", default="1-53")
    ap.add_argument("--patron", nargs="*", default=[], help="plantillas con {anio},{se},{se2}")
    ap.add_argument("--solo-listar", action="store_true")
    a = ap.parse_args(argv)

    alm = Almacen()
    urls: list[str] = []
    for ind in a.indice:
        urls += [u for u in rastrear_indice(ind) if es_gaceta(u, a.tipo)]
    if a.urls_file:
        urls += [l.strip() for l in open(a.urls_file) if l.strip() and not l.startswith("#")]
    if a.sondear:
        for y in a.anio or []:
            for se in rango(a.semanas):
                for u in urls_candidatas(a.tipo, y, se, a.patron):
                    h = requests.head(u, headers=UA, timeout=30, allow_redirects=True)
                    if h.status_code == 200:
                        urls.append(u)
                        break
    urls = sorted(set(urls))
    print(f"{len(urls)} URL(s) candidatas")
    if a.solo_listar:
        print("\n".join(urls))
        return 0
    regs = [r for u in urls if (r := descargar(alm, u, a.tipo))]
    registrar(alm, regs)
    print(f"descargados: {len(regs)} / {len(urls)}")
    return 0 if regs or not urls else 1


if __name__ == "__main__":
    sys.exit(main())
