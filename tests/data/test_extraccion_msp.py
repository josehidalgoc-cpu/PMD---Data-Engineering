"""Prueba del extractor con PDFs SINTÉTICOS que imitan el diseño observado en las gacetas reales
(filas con nombre de provincia a la izquierda; tasas con coma decimal; enteros con punto de miles;
cabecera 'SE 1 - 43 / SE - 44'). La validación contra PDFs reales debe hacerse con --debug (ver README)."""
import io

import pandas as pd
import pytest
from reportlab.lib.pagesizes import landscape, A4
from reportlab.pdfgen import canvas

from ingesta.comun.provincias import IDS, PROVINCIAS
from ingesta.msp.construir_serie_semanal import construir
from ingesta.msp.extraer_tablas import a_entero, meta_texto, procesar_pdf


def miles_es(n: int) -> str:
    return f"{n:,}".replace(",", ".")


def pdf_vectores(anio=2026, se_titulo=45, ultima=44, totales=None, corrompe=False) -> bytes:
    """Gaceta ETV sintética con tabla provincial en orden NO alfabético."""
    totales = totales or {pid: 20 + 7 * int(pid) for pid in IDS}
    nacional = sum(totales.values())
    buf = io.BytesIO()
    c = canvas.Canvas(buf, pagesize=landscape(A4))
    c.setFont("Helvetica", 8)
    c.drawString(30, 570, f"Gaceta correspondiente a la Semana Epidemiológica (SE) {se_titulo},")
    c.drawString(30, 558, f"Ecuador año {anio} (corte 14/11/{anio})")
    c.showPage()
    c.setFont("Helvetica", 8)
    c.drawString(30, 570, "Dengue")
    c.drawString(30, 558, f"Semana Epidemiológica (SE) {se_titulo} / Ecuador año {anio}")
    c.drawString(30, 546, f"Hasta la SE {se_titulo} de {anio}, se han notificado {miles_es(nacional)} casos de dengue, lo que")
    y = 520
    c.drawString(30, y, "PROVINCIA")
    c.drawString(200, y, f"Tasa SE 1 - {ultima - 1}")
    c.drawString(300, y, f"Casos SE 1 - {ultima - 1}")
    c.drawString(400, y, f"SE - {ultima}")
    c.drawString(480, y, "Tasa Total")
    c.drawString(560, y, "Casos Total")
    orden = list(reversed(IDS))
    for k, pid in enumerate(orden):
        y -= 14
        tot = totales[pid] + (999 if corrompe and k == 3 else 0)
        sem_ult = tot // 10
        c.drawString(30, y, PROVINCIAS[pid].upper().replace("Í", "I").replace("Á", "A").replace("Ó", "O").replace("Ñ", "Ñ")
                     .replace("SANTO DOMINGO DE LOS TSÁCHILAS", "SANTO DOMINGO").replace("SANTO DOMINGO DE LOS TSACHILAS", "SANTO DOMINGO"))
        c.drawString(210, y, "12,50")
        c.drawString(310, y, miles_es(tot - sem_ult))
        c.drawString(410, y, str(sem_ult))
        c.drawString(490, y, "13,75")
        c.drawString(570, y, miles_es(tot))
    y -= 14
    c.drawString(30, y, "Total")
    c.drawString(570, y, miles_es(nacional))
    # distractor: tabla de muertes con provincias repetidas y números de edad
    c.showPage()
    c.setFont("Helvetica", 8)
    c.drawString(30, 570, "Detalle de muertes por dengue en Ecuador")
    for i in range(6):
        c.drawString(30, 550 - 12 * i, f"GUAYAS GUAYAQUIL TARQUI {i + 1} De 20 a 49 años")
    c.save()
    return buf.getvalue()


def test_a_entero_es():
    assert a_entero("9.528", "vectores") == 9528
    assert a_entero("23", "vectores") == 23
    assert a_entero("3,93", "vectores") is None        # tasa
    assert a_entero("1,920", "zoonoticas") == 1920
    assert a_entero("0.4764", "zoonoticas") is None


def test_meta_texto_cabecera():
    m = meta_texto("Ecuador año 2026 (corte 14/11/2026) PROVINCIA SE 1 - 43 Tasa SE - 44 Total")
    assert (m["anio"], m["ultima_semana"], m["fecha_corte"]) == (2026, 44, "2026-11-14")


def test_extrae_24_provincias_y_valida_suma():
    filas, _ = procesar_pdf(pdf_vectores(), "vectores", {"url": "u", "sha256": "s"}, debug=True)
    assert len(filas) == 24
    assert {f["estado"] for f in filas} == {"ok"}
    assert filas[0]["anio"] == 2026 and filas[0]["ultima_semana"] == 44 and filas[0]["fecha_corte_gaceta"] == "2026-11-14"
    por = {f["provincia_id"]: f["acumulado_casos"] for f in filas}
    assert por["09"] == 20 + 7 * 9 and por["23"] == 20 + 7 * 23     # Santo Domingo con alias
    assert por["20"] == 20 + 7 * 20


def test_suma_que_no_cuadra_se_marca_revisar():
    filas, _ = procesar_pdf(pdf_vectores(corrompe=True), "vectores", {}, debug=False)
    assert all(f["estado"].startswith("revisar_suma") for f in filas)


def test_serie_semanal_diferencias_y_flags():
    def g(ult, tot09, **kw):
        return {"enfermedad": "dengue", "provincia_id": "09", "anio": 2026, "ultima_semana": ult, "acumulado_casos": tot09,
                "estado": "ok", "url": f'test://gaceta/{ult}', "descargado_en": "2026-12-01", "last_modified": "Fri, 13 Nov 2026 10:00:00 GMT", **kw}
    df = pd.DataFrame([g(1, 50), g(2, 80), g(3, 75), g(5, 120)])   # SE3 revisión negativa; SE4 no existe
    out = construir(df).set_index("semana_epidemiologica")
    assert out.loc[1, "casos"] == 50                                 # semana 1 = acumulado
    assert out.loc[2, "casos"] == 30
    assert pd.isna(out.loc[3, "casos"]) and out.loc[3, "flag"] == "revision_negativa"
    assert pd.isna(out.loc[5, "casos"]) and out.loc[5, "flag"] == "falta_gaceta"   # no se reparte entre semanas
    assert out.loc[2, "disponible_desde"] == "2026-11-13T10:00:00+00:00"
    assert 4 not in out.index


def test_serie_ignora_gacetas_no_validadas():
    df = pd.DataFrame([{"enfermedad": "dengue", "provincia_id": "09", "anio": 2026, "ultima_semana": 1, "acumulado_casos": 5,
                        "estado": "revisar_suma_1_vs_[2]", "descargado_en": "x"}])
    assert construir(df).empty


def pdf_zoo(filas: dict[str, tuple[int, int]], total: int) -> bytes:
    buf = io.BytesIO()
    c = canvas.Canvas(buf, pagesize=landscape(A4))
    c.setFont("Helvetica", 8)
    c.drawString(30, 570, "ENFERMEDADES ZOONOTICA Leptospira")
    c.drawString(30, 558, "ECUADOR 2025 SE 01-25")
    y = 520
    c.drawString(30, y, "Prov.Domic")
    c.drawString(200, y, "SE 01-24")
    c.drawString(280, y, "SE 25")
    c.drawString(360, y, "Total")
    for nombre, (ant, ult) in filas.items():
        y -= 14
        c.drawString(30, y, nombre)
        c.drawString(210, y, f"{ant:,}")
        c.drawString(290, y, str(ult))
        c.drawString(370, y, f"{ant + ult:,}")
    y -= 14
    c.drawString(30, y, "Total")
    c.drawString(370, y, f"{total:,}")
    c.save()
    return buf.getvalue()


def test_zoonoticas_ausentes_son_cero_solo_si_la_suma_cuadra():
    datos = {"GUAYAS": (1200, 30), "ESMERALDAS": (3, 0), "SANTO DOMINGO": (10, 2)}
    ok, _ = procesar_pdf(pdf_zoo(datos, 1245), "zoonoticas", {})
    por = {f["provincia_id"]: f["acumulado_casos"] for f in ok}
    assert len(ok) == 24 and por["09"] == 1230 and por["23"] == 12 and por["01"] == 0   # Azuay ausente = 0
    assert ok[0]["ultima_semana"] == 25 and ok[0]["anio"] == 2025
    mal, _ = procesar_pdf(pdf_zoo(datos, 9999), "zoonoticas", {})
    assert len(mal) == 3 and all(f["estado"].startswith("revisar") for f in mal)         # ausentes NO se asumen 0


@pytest.mark.parametrize("txt,esperado", [
    ("hasta la SE 43 se han notificado 35 521 casos confirmados de Dengue.", 35521),
    ("Para el año 2025, hasta la SE 46 han notificado 36 166 casos.", 36166),
    ("Hasta la SE 45 de 2026, se han notificado 48.422 casos de dengue", 48422),
    ("En el año 2024, se notificaron 61.400 casos.", None),
])
def test_total_nacional_formatos_msp(txt, esperado):
    assert meta_texto(txt)["total_nacional"] == esperado


def test_cabecera_2025_se1_27_se28():
    assert meta_texto("PROVINCIA DCSA SE 1 - 27 SE 28 DG SE 1 - 27 SE 28 Total")["ultima_semana"] == 28
