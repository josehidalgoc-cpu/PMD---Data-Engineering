"""Reproduce el histórico semana a semana en Kafka (`casos-reportados` y `clima`).

* Orden cronológico por semana epidemiológica; por semana se emiten los DOS eventos de cada una de las
  24 provincias aunque falten mediciones (campos null).
* Key = `provincia_id|anio|semana(2 dígitos)`; `event_id` determinista; `revision` = 1 (o --revision).
* Cabeceras Kafka: `fecha_simulada` (fin de la semana) y `run_id`; el timestamp del mensaje es el
  momento real del envío (no se confunden).
* Velocidad configurable (--delay-seconds por semana). No usa servicios externos: lee HDFS/local.
* Es un replay RETROSPECTIVO del snapshot consolidado, no una prueba de disponibilidad en tiempo real.
Ejemplos:
  python -m productores.replay_producer --desde 2025-01 --hasta 2025-12 --delay-seconds 2
  python -m productores.replay_producer --dry-run --desde 2025-01 --hasta 2025-02     # sin Kafka
"""
from __future__ import annotations

import argparse
import os
import sys
import time
import uuid

from ingesta.comun.almacen import Almacen
from productores import eventos as ev
from productores.lectura_historico import leer_historico


def _ys(txt: str) -> tuple[int, int]:
    a, s = txt.split("-")
    return int(a), int(s)


def mensajes_semana(filas: list[dict], revision: int = 1):
    """Genera (topic, key, evento) de una semana: casos y clima por provincia."""
    for f in filas:
        k = ev.clave(f["provincia_id"], f["anio"], f["semana_epidemiologica"])
        yield ev.TOPIC_CASOS, k, ev.evento_casos(f, revision)
        yield ev.TOPIC_CLIMA, k, ev.evento_clima(f, revision)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--desde", help="AAAA-SS (inclusive)")
    ap.add_argument("--hasta", help="AAAA-SS (inclusive)")
    ap.add_argument("--delay-seconds", type=float, default=float(os.getenv("REPLAY_DELAY_SECONDS", "1.0")))
    ap.add_argument("--revision", type=int, default=1)
    ap.add_argument("--run-id", default=os.getenv("RUN_ID", f"replay-{uuid.uuid4().hex[:8]}"))
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    ap.add_argument("--historico", default=os.getenv("HISTORICAL_PATH", "/processed/historico-semanal"))
    ap.add_argument("--dry-run", action="store_true", help="valida y muestra, sin enviar a Kafka")
    a = ap.parse_args(argv)

    filas = leer_historico(Almacen(), a.historico if a.historico.startswith("/") else "/" + a.historico)
    if a.desde:
        filas = [f for f in filas if (f["anio"], f["semana_epidemiologica"]) >= _ys(a.desde)]
    if a.hasta:
        filas = [f for f in filas if (f["anio"], f["semana_epidemiologica"]) <= _ys(a.hasta)]
    if not filas:
        print("No hay filas en el rango pedido", file=sys.stderr)
        return 1

    prod = None
    if not a.dry_run:
        from confluent_kafka import Producer
        prod = Producer({"bootstrap.servers": a.bootstrap, "enable.idempotence": True, "acks": "all",
                         "linger.ms": 20, "compression.type": "snappy"})
    semanas: dict[tuple[int, int], list[dict]] = {}
    for f in filas:
        semanas.setdefault((f["anio"], f["semana_epidemiologica"]), []).append(f)

    total = 0
    for (anio, se), grupo in sorted(semanas.items()):
        for topic, key, evento in mensajes_semana(grupo, a.revision):
            errs = ev.validar(topic, evento)
            if errs:
                raise SystemExit(f"Evento inválido {evento.get('event_id')}: {errs}")
            if prod is None:
                print(topic, key, ev.serializar(evento).decode()[:160])
            else:
                prod.produce(topic, key=key.encode(), value=ev.serializar(evento),
                             headers=[("fecha_simulada", str(evento["fecha_fin_semana"]).encode()),
                                      ("run_id", a.run_id.encode())])
                prod.poll(0)
            total += 1
        if prod is not None:
            prod.flush(30)
        print(f"[{a.run_id}] SE {anio}-{se:02d}: {len(grupo) * 2} eventos")
        time.sleep(a.delay_seconds)
    print(f"Listo: {total} eventos")
    return 0


if __name__ == "__main__":
    sys.exit(main())
