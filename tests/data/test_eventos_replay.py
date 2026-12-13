import json
from datetime import date, datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingesta.comun.almacen import Almacen
from productores import eventos as ev
from productores.consumidor_prueba import verificar
from productores.lectura_historico import leer_historico
from productores.replay_producer import main as replay_main, mensajes_semana


def fila(pid="09", prov="Guayas", anio=2025, se=2, **kw):
    base = dict(provincia_id=pid, provincia=prov, anio=anio, semana_epidemiologica=se,
                fecha_inicio_semana=date(2025, 1, 5), fecha_fin_semana=date(2025, 1, 11), casos_dengue=45,
                casos_leptospirosis=0, lluvia_mm=87.5, temperatura_media_c=28.4, humedad_media_pct=84.2,
                agua_estancada_pct=None, densidad_poblacional=250.0, fecha_corte=date(2026, 11, 30),
                casos_dengue_disponible_desde=None, casos_leptospirosis_disponible_desde=None, clima_disponible_desde=None)
    base.update(kw)
    return base


def test_eventos_ejemplo_del_contrato():
    e = ev.evento_casos(fila(casos_leptospirosis=3))
    assert e["event_id"] == "casos-reportados|09|2025|02|1" and e["revision"] == 1
    assert ev.clave("09", 2025, 2) == "09|2025|02"
    assert ev.validar(ev.TOPIC_CASOS, e) == []
    c = ev.evento_clima(fila())
    assert c["event_id"] == "clima|09|2025|02|1" and c["agua_estancada_pct"] is None   # null explícito, no omitido
    assert ev.validar(ev.TOPIC_CLIMA, c) == []
    assert set(c) == set(json.loads(ev.serializar(c)))


def test_nan_y_cero_confirmado():
    e = ev.evento_clima(fila(lluvia_mm=float("nan"), humedad_media_pct=float("inf")))
    assert e["lluvia_mm"] is None and e["humedad_media_pct"] is None
    z = ev.evento_casos(fila(casos_dengue=0, casos_leptospirosis=None))
    assert z["casos_dengue"] == 0 and z["casos_leptospirosis"] is None


def test_timestamps_utc():
    e = ev.evento_casos(fila(casos_dengue_disponible_desde=datetime(2026, 11, 13, 10, 0, tzinfo=timezone.utc)))
    assert e["casos_dengue_disponible_desde"] == "2026-11-13T10:00:00Z"


@pytest.mark.parametrize("cambio", [{"provincia_id": "9"}, {"semana_epidemiologica": 54}, {"casos_dengue": -1}])
def test_eventos_invalidos(cambio):
    e = ev.evento_casos(fila())
    e.update(cambio)
    assert ev.validar(ev.TOPIC_CASOS, e)


def test_humedad_fuera_de_rango_clima():
    e = ev.evento_clima(fila())
    e["humedad_media_pct"] = 120
    assert ev.validar(ev.TOPIC_CLIMA, e)


def test_dos_eventos_por_provincia_y_misma_clave():
    msgs = list(mensajes_semana([fila("01", "Azuay"), fila("09")]))
    assert [m[0] for m in msgs] == ["casos-reportados", "clima"] * 2
    assert msgs[0][1] == msgs[1][1] == "01|2025|02"


@pytest.fixture
def hist_local(tmp_path):
    for anio, se, ini in ((2024, 52, date(2024, 12, 22)), (2025, 1, date(2024, 12, 29)), (2025, 2, date(2025, 1, 5))):
        for pid, nom in (("09", "Guayas"), ("01", "Azuay")):
            f = fila(pid, nom, anio, se, fecha_inicio_semana=ini, fecha_fin_semana=date.fromordinal(ini.toordinal() + 6))
            t = pa.Table.from_pylist([{k: v for k, v in f.items() if k not in ("anio", "semana_epidemiologica")}])
            d = tmp_path / f"processed/historico-semanal/anio={anio}/semana_epidemiologica={se}"
            d.mkdir(parents=True, exist_ok=True)
            pq.write_table(t, d / f"part-{pid}.snappy.parquet", compression="snappy")
    return tmp_path


def test_lectura_historico_ordenada_y_particiones(hist_local):
    filas = leer_historico(Almacen(f"file://{hist_local}"))
    assert [(f["anio"], f["semana_epidemiologica"], f["provincia_id"]) for f in filas] == [
        (2024, 52, "01"), (2024, 52, "09"), (2025, 1, "01"), (2025, 1, "09"), (2025, 2, "01"), (2025, 2, "09")]


def test_replay_dry_run_cronologico(hist_local, monkeypatch, capsys):
    monkeypatch.setenv("HDFS_URI", f"file://{hist_local}")
    assert replay_main(["--dry-run", "--delay-seconds", "0", "--desde", "2024-52", "--hasta", "2025-01"]) == 0
    out = capsys.readouterr().out
    assert "Listo: 8 eventos" in out
    assert out.index("SE 2024-52") < out.index("SE 2025-01") and "SE 2025-02" not in out


def _msgs(eventos):
    return [(t, ev.clave(e["provincia_id"], e["anio"], e["semana_epidemiologica"]), ev.serializar(e)) for t, e in eventos]


def test_consumidor_verifica_ok_y_detecta_problemas():
    par = [(ev.TOPIC_CASOS, ev.evento_casos(fila())), (ev.TOPIC_CLIMA, ev.evento_clima(fila()))]
    assert verificar(_msgs(par))["ok"] is True
    assert verificar(_msgs(par[:1]))["ok"] is False                                   # sin pareja en clima
    assert verificar([("clima", "otra|clave", ev.serializar(ev.evento_clima(fila())))])["ok"] is False
    assert verificar([("clima", "09|2025|02", b"\xff\xfe no json")])["ok"] is False
