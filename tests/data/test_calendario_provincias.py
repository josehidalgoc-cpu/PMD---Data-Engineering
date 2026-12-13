from datetime import date

import pytest

from ingesta.comun import calendario_epi as c
from ingesta.comun.provincias import IDS, PROVINCIAS, buscar_id, normalizar


def test_ejemplo_del_contrato_se2_2025():
    assert c.inicio_semana(2025, 2) == date(2025, 1, 5)
    assert c.fin_semana(2025, 2) == date(2025, 1, 11)


def test_se1_2025_inicia_en_diciembre_2024():
    assert c.inicio_se1(2025) == date(2024, 12, 29)


def test_gaceta_se45_2026_corte_14_nov():
    # la gaceta ETV SE 45 dice "corte 14/11/2026"
    assert c.verificar_contra_corte(2026, 45, date(2026, 11, 14))
    assert c.inicio_semana(2026, 45) == date(2026, 11, 8)


def test_semanas_por_anio():
    assert c.semanas_en_anio(2020) == 53      # SE1-2020 inicia 2019-12-29, SE1-2021 inicia 2021-01-03
    assert c.semanas_en_anio(2025) == 53      # las gacetas 2025 citan "hasta la SE 53"
    assert c.semanas_en_anio(2024) == 52


def test_fecha_a_semana_cruza_anio():
    assert c.fecha_a_semana(date(2024, 12, 29)) == (2025, 1)
    assert c.fecha_a_semana(date(2024, 12, 28)) == (2024, 52)
    assert c.fecha_a_semana(date(2026, 1, 3)) == (2025, 53)


def test_semana_anterior_cruza_cambio_de_anio():
    assert c.semana_anterior(2025, 2, 1) == (2025, 1)
    assert c.semana_anterior(2025, 2, 2) == (2024, 52)
    assert c.semana_anterior(2026, 2, 3) == (2025, 52)   # 2025 tiene 53 semanas


def test_calendario_sin_semanas_futuras_ni_duplicadas():
    cal = c.generar_calendario(date(2024, 12, 1), date(2025, 1, 15))
    assert cal[-1].fin <= date(2025, 1, 15)
    assert len({(s.anio, s.semana) for s in cal}) == len(cal)
    assert cal[-1].fin == date(2025, 1, 11)   # la semana que termina el 18 no está completa


def test_semana_invalida():
    with pytest.raises(ValueError):
        c.inicio_semana(2024, 53)


def test_24_provincias_ids_con_cero():
    assert len(IDS) == 24 and IDS[0] == "01" and "09" in PROVINCIAS


@pytest.mark.parametrize("txt,esperado", [
    ("SANTO DOMINGO", "23"), ("SANTO DOMINGO DE LOS TSACHILAS", "23"), ("MANABI", "13"), ("GALAPAGOS", "20"),
    ("ZAMORA CHINCHIPE", "19"), ("ELORO", "07"), ("Los Ríos", "12"), ("SUCUMBIOS", "21"), ("ZONA NO DELIMITADA", None),
])
def test_buscar_id(txt, esperado):
    assert buscar_id(txt) == esperado


def test_normalizar():
    assert normalizar("Cañar ") == "CANAR"
