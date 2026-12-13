"""Consumidor independiente: decodifica y valida los eventos de `casos-reportados` y `clima`.

Criterio de aceptación (contrato §9): ambos tópicos reproducen eventos válidos con las mismas claves.
Verifica: JSON UTF-8, esquema, key == provincia_id|anio|SS, event_id coherente, y que el conjunto de
claves de casos y clima coincida. Sale con código 1 si algo falla.
Uso: python -m productores.consumidor_prueba --max-mensajes 480 --timeout 60
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import uuid

from productores import eventos as ev


def verificar(msgs: list[tuple[str, str, bytes]]) -> dict:
    """msgs: [(topic, key, value_bytes)] -> informe."""
    claves = {ev.TOPIC_CASOS: set(), ev.TOPIC_CLIMA: set()}
    errores: list[str] = []
    for topic, key, val in msgs:
        try:
            e = json.loads(val.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as x:
            errores.append(f"{topic}: JSON inválido ({x})")
            continue
        for m in ev.validar(topic, e):
            errores.append(f"{topic} {key}: {m}")
        if key != ev.clave(e.get("provincia_id", ""), e.get("anio", 0), e.get("semana_epidemiologica", 0)):
            errores.append(f"{topic}: key '{key}' no coincide con el contenido")
        claves[topic].add(key)
    solo_casos, solo_clima = claves[ev.TOPIC_CASOS] - claves[ev.TOPIC_CLIMA], claves[ev.TOPIC_CLIMA] - claves[ev.TOPIC_CASOS]
    if solo_casos or solo_clima:
        errores.append(f"claves sin pareja: casos={len(solo_casos)} clima={len(solo_clima)}")
    return {"mensajes": len(msgs), "claves_casos": len(claves[ev.TOPIC_CASOS]), "claves_clima": len(claves[ev.TOPIC_CLIMA]),
            "errores": errores[:20], "n_errores": len(errores), "ok": not errores and len(msgs) > 0}


def main(argv=None) -> int:
    from confluent_kafka import Consumer
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    ap.add_argument("--max-mensajes", type=int, default=100000)
    ap.add_argument("--timeout", type=float, default=30.0, help="segundos sin mensajes nuevos para terminar")
    a = ap.parse_args(argv)
    c = Consumer({"bootstrap.servers": a.bootstrap, "group.id": f"verif-{uuid.uuid4().hex[:6]}",
                  "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([ev.TOPIC_CASOS, ev.TOPIC_CLIMA])
    msgs, ultimo = [], time.time()
    while len(msgs) < a.max_mensajes and time.time() - ultimo < a.timeout:
        m = c.poll(1.0)
        if m is None or m.error():
            continue
        ultimo = time.time()
        msgs.append((m.topic(), m.key().decode() if m.key() else "", m.value()))
    c.close()
    rep = verificar(msgs)
    print(json.dumps(rep, indent=2, ensure_ascii=False))
    return 0 if rep["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
