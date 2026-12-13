"""Genera contratos/fixtures/sintetico/ (SINTÉTICO, no son datos reales):
  processed/historico-semanal/   Parquet particionado según el contrato (2023-10 a 2025-06, cruza 2 cambios de año)
  processed/_metadata/           manifiesto + validación (con aviso de datos sintéticos)
  raw/cartografia/provincias.geojson   24 rectángulos (NO es la geografía real), IDs reales
  kafka/casos-reportados.jsonl, clima.jsonl   eventos de ejemplo (key<TAB>json)
Uso: python -m tests.data.generar_fixture_sintetico
"""
import json
import os
import shutil
import tempfile
from datetime import date
from pathlib import Path

from ingesta.comun.almacen import Almacen
from ingesta.comun.provincias import IDS, PROVINCIAS
from procesamiento.batch import integrar_historico as ih
from productores import eventos as ev
from productores.lectura_historico import leer_historico
from productores.replay_producer import mensajes_semana
from tests.data.make_synthetic import crear_raw

DESTINO = Path(__file__).resolve().parents[2] / "contratos" / "fixtures" / "sintetico"


def geojson_sintetico() -> dict:
    feats = []
    for i, pid in enumerate(IDS):
        x, y = -81.0 + (i % 6) * 1.0, -4.5 + (i // 6) * 1.5
        feats.append({"type": "Feature",
                      "properties": {"provincia_id": pid, "provincia": PROVINCIAS[pid]},
                      "geometry": {"type": "Polygon", "coordinates": [[[x, y], [x + .9, y], [x + .9, y + 1.4], [x, y + 1.4], [x, y]]]}})
    return {"type": "FeatureCollection", "name": "SINTETICO_no_es_geografia_real", "features": feats}


def main() -> None:
    if DESTINO.exists():
        shutil.rmtree(DESTINO)
    with tempfile.TemporaryDirectory() as tmp:
        raiz = Path(tmp)
        crear_raw(raiz, date(2023, 10, 1), date(2025, 6, 28))
        os.environ["HDFS_URI"] = f"file://{raiz}"
        assert ih.main(["--fecha-corte", "2025-06-28", "--fecha-inicio", "2023-10-01"]) == 0
        shutil.copytree(raiz / "processed", DESTINO / "processed")
        filas = leer_historico(Almacen(f"file://{raiz}"))
    meta = DESTINO / "processed/_metadata/historico-semanal.json"
    m = json.loads(meta.read_text())
    m["AVISO"] = "DATOS SINTÉTICOS para desarrollo: no usar como evidencia de desempeño ni de situación epidemiológica."
    meta.write_text(json.dumps(m, indent=2, ensure_ascii=False))
    for p in list((DESTINO / "processed").rglob(".*.crc")) + list((DESTINO / "processed").rglob("_SUCCESS")):
        p.unlink()
    (DESTINO / "raw/cartografia").mkdir(parents=True)
    (DESTINO / "raw/cartografia/provincias.geojson").write_text(json.dumps(geojson_sintetico()))
    (DESTINO / "kafka").mkdir()
    sem = sorted({(f["anio"], f["semana_epidemiologica"]) for f in filas})
    elegidas = {(2024, 51), (2024, 52), (2025, 1), (2025, 2)}          # incluye cambio de año
    assert elegidas <= set(sem)
    abiertos = {ev.TOPIC_CASOS: open(DESTINO / "kafka/casos-reportados.jsonl", "w"), ev.TOPIC_CLIMA: open(DESTINO / "kafka/clima.jsonl", "w")}
    for s in sorted(elegidas):
        for topic, key, e in mensajes_semana([f for f in filas if (f["anio"], f["semana_epidemiologica"]) == s]):
            assert not ev.validar(topic, e)
            abiertos[topic].write(f"{key}\t{ev.serializar(e).decode()}\n")
    for f in abiertos.values():
        f.close()
    (DESTINO / "README.md").write_text(
        "# Fixtures SINTÉTICOS\n\nGenerados con `python -m tests.data.generar_fixture_sintetico`. **No son datos reales.**\n\n"
        "- `processed/historico-semanal/`: Parquet Snappy particionado por `anio`/`semana_epidemiologica` (contrato §3), 24 provincias,\n"
        "  2023-SE40 a 2025-SE26, con nulos (casos sin publicar, agua sin cobertura SAR, lluvia/clima incompletos), picos de brote en Guayas (09) y Manabí (13)\n"
        "  y cambios de año. `*_disponible_desde` y `clima_disponible_desde` son null (no recuperables).\n"
        "- `raw/cartografia/provincias.geojson`: rectángulos con IDs oficiales; sirve para probar el join por `provincia_id`.\n"
        "- `kafka/*.jsonl`: eventos de 4 semanas (2024-SE51 a 2025-SE02), formato `key<TAB>json`.\n"
        "- Para usarlos: `HDFS_URI=file://$PWD/contratos/fixtures/sintetico`.\n")
    print("OK ->", DESTINO)


if __name__ == "__main__":
    main()
